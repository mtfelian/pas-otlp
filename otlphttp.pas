unit OtlpHttp;

{$mode objfpc}{$H+}

interface

uses libcurl;

type
  TOtlpHttpResponse = record
    Status: LongInt;
    Body: RawByteString;
    // A negative RetryAfterMS means the receiver supplied no usable delay.
    RetryAfterMS: Int64;
    Retryable: Boolean;
    ErrorCode: string;
  end;

  // Return True to cancel an in-flight transfer from its progress callback.
  TOtlpCancelled = function: Boolean of object;

  // One client per worker thread. Reuse it across requests for connection reuse.
  TOtlpHttpClient = class
  private
    FHandle: PCURL;
  public
    // Allocate a reusable libcurl handle. Raises if HTTP transport cannot
    // initialize or libcurl lacks asynchronous DNS.
    constructor Create;

    // Release the libcurl handle and its cached connections after the last Post.
    destructor Destroy; override;

    // Send one JSON request. A positive TimeoutMS bounds the attempt including
    // connection setup. Use nil for Cancelled when no callback is needed.
    // The response reports whether a failed attempt is retryable.
    function Post(const URL: string; const Body: RawByteString; Insecure: Boolean;
      TimeoutMS: Cardinal; Cancelled: TOtlpCancelled): TOtlpHttpResponse;
  end;

// Construct the default trace endpoint from an HTTP(S) base URL. An empty
// base URL stays empty so callers can disable export.
function TraceEndpoint(const BaseURL: string): string;

implementation

uses SysUtils, StrUtils, Math, DateUtils, URIParser, ctypes;

const
  MAX_RESPONSE = 65536;

type
  PTransfer = ^TTransfer;
  TTransfer = record
    Response: RawByteString;
    TooLarge: Boolean;
    RetryAfter: string;
    Cancelled: TOtlpCancelled;
  end;

var CurlStatus: CURLcode;

function TraceEndpoint(const BaseURL: string): string;
var URI: TURI;
begin
  Result := Trim(BaseURL);
  if Result = '' then Exit;
  if Length(Result) > 2048 then
    raise EArgumentException.Create('OTLP endpoint is too long');
  URI := ParseURI(Result);
  if (not SameText(URI.Protocol, 'https') and not SameText(URI.Protocol, 'http')) or
    (URI.Host = '') or (URI.Username <> '') or (URI.Password <> '') or
    (Pos('?', Result) <> 0) or (Pos('#', Result) <> 0) or
    (Pos(#10, Result) <> 0) or (Pos(#13, Result) <> 0) then
    raise EArgumentException.Create('Invalid OTLP HTTP endpoint');
  while (Length(Result) > 0) and (Result[Length(Result)] = '/') do
    Delete(Result, Length(Result), 1);
  Result := Result + '/v1/traces';
end;

function ReceiveBody(Buffer: Pointer; Size, Count: csize_t; Data: Pointer): csize_t; cdecl;
var Transfer: PTransfer; OldLength: SizeInt;
begin
  Result := Size * Count;
  Transfer := PTransfer(Data);
  if Transfer^.TooLarge then Exit;
  OldLength := Length(Transfer^.Response);
  if Result > MAX_RESPONSE - OldLength then
  begin
    // Consume the remainder without retaining it so status and headers survive.
    Transfer^.TooLarge := True;
    Exit;
  end;
  if Result = 0 then Exit;
  SetLength(Transfer^.Response, OldLength + Result);
  Move(Buffer^, Transfer^.Response[OldLength + 1], Result);
end;

function ReceiveHeader(Buffer: Pointer; Size, Count: csize_t; Data: Pointer): csize_t; cdecl;
var Line: RawByteString;
begin
  Result := Size * Count;
  if (Result < 5) or (Result > 256) then Exit;
  SetString(Line, PAnsiChar(Buffer), Result);
  // A transfer can include more than one HTTP response header block.
  if AnsiStartsText('HTTP/', Line) then PTransfer(Data)^.RetryAfter := ''
  else if AnsiStartsText('Retry-After:', Line) then
    PTransfer(Data)^.RetryAfter := Trim(Copy(Line, 13, MaxInt));
end;

function TransferProgress(Data: Pointer; ReceivedTotal, Received,
  SentTotal, Sent: curl_off_t): LongInt; cdecl;
begin
  Result := Ord(Assigned(PTransfer(Data)^.Cancelled) and PTransfer(Data)^.Cancelled());
end;

function RetryDelay(const Value: string): Int64;
var Seconds: Int64;
begin
  if Value = '' then Exit(-1);
  if not TryStrToInt64(Value, Seconds) then
  begin
    Seconds := curl_getdate(PChar(Value), nil);
    if Seconds < 0 then Exit(-1);
    Seconds := Max(Int64(0), Seconds - DateTimeToUnix(Now, False));
  end;
  if Seconds < 0 then Exit(-1);
  Result := Min(Seconds, Int64(86400)) * 1000;
end;

constructor TOtlpHttpClient.Create;
var Info: Pcurl_version_info_data;
begin
  inherited Create;
  if CurlStatus <> CURLE_OK then raise Exception.Create('libcurl initialization failed');
  Info := curl_version_info(CURLVERSION_NOW);
  // With signals disabled on the worker, timeout enforcement during DNS
  // resolution depends on an asynchronous resolver.
  if (Info = nil) or ((Info^.features and CURL_VERSION_ASYNCHDNS) = 0) then
    raise Exception.Create('libcurl needs asynchronous DNS for bounded HTTP timeouts');
  FHandle := curl_easy_init;
  if FHandle = nil then raise Exception.Create('libcurl handle initialization failed');
end;

destructor TOtlpHttpClient.Destroy;
begin
  if FHandle <> nil then curl_easy_cleanup(FHandle);
  inherited Destroy;
end;

function TOtlpHttpClient.Post(const URL: string; const Body: RawByteString;
  Insecure: Boolean; TimeoutMS: Cardinal; Cancelled: TOtlpCancelled): TOtlpHttpResponse;
var
  Headers, Updated: Pcurl_slist;
  Status: clong;
  Res: CURLcode;
  Transfer: TTransfer;

  procedure NumberOption(Code: CURLoption; Value: clong);
  begin
    if curl_easy_setopt(FHandle, Code, [Value]) <> CURLE_OK then
      raise Exception.Create('libcurl rejected an HTTP setting');
  end;

  procedure PointerOption(Code: CURLoption; Value: Pointer);
  begin
    if curl_easy_setopt(FHandle, Code, [Value]) <> CURLE_OK then
      raise Exception.Create('libcurl rejected an HTTP setting');
  end;

begin
  Result := Default(TOtlpHttpResponse);
  Result.RetryAfterMS := -1;
  Status := 0;
  Transfer := Default(TTransfer);
  Transfer.Cancelled := Cancelled;
  Headers := curl_slist_append(nil, 'Content-Type: application/json');
  if Headers = nil then raise EOutOfMemory.Create('Cannot allocate HTTP headers');
  try
    Updated := curl_slist_append(Headers, 'Accept: application/json');
    if Updated = nil then raise EOutOfMemory.Create('Cannot allocate HTTP headers');
    Headers := Updated;
    curl_easy_reset(FHandle);
    PointerOption(CURLOPT_URL, PChar(URL));
    NumberOption(CURLOPT_PROTOCOLS, CURLPROTO_HTTP or CURLPROTO_HTTPS);
    PointerOption(CURLOPT_HTTPHEADER, Headers);
    NumberOption(CURLOPT_POST, 1);
    PointerOption(CURLOPT_POSTFIELDS, PAnsiChar(Body));
    NumberOption(CURLOPT_POSTFIELDSIZE, Length(Body));
    NumberOption(CURLOPT_NOSIGNAL, 1);
    NumberOption(CURLOPT_CONNECTTIMEOUT_MS, Min(TimeoutMS, 2000));
    NumberOption(CURLOPT_TIMEOUT_MS, TimeoutMS);
    NumberOption(CURLOPT_SSL_VERIFYPEER, Ord(not Insecure));
    NumberOption(CURLOPT_SSL_VERIFYHOST, 2 * Ord(not Insecure));
    PointerOption(CURLOPT_WRITEFUNCTION, @ReceiveBody);
    PointerOption(CURLOPT_WRITEDATA, @Transfer);
    PointerOption(CURLOPT_HEADERFUNCTION, @ReceiveHeader);
    PointerOption(CURLOPT_HEADERDATA, @Transfer);
    NumberOption(CURLOPT_NOPROGRESS, 0);
    PointerOption(CURLOPT_XFERINFOFUNCTION, @TransferProgress);
    PointerOption(CURLOPT_XFERINFODATA, @Transfer);
    Res := curl_easy_perform(FHandle);
    curl_easy_getinfo(FHandle, CURLINFO_RESPONSE_CODE, [@Status]);
    Result.Status := Status;
    Result.RetryAfterMS := RetryDelay(Transfer.RetryAfter);
    Result.Body := Transfer.Response;
    if Res <> CURLE_OK then
    begin
      Result.Retryable := Res in [CURLE_COULDNT_RESOLVE_PROXY, CURLE_COULDNT_RESOLVE_HOST,
        CURLE_COULDNT_CONNECT, CURLE_OPERATION_TIMEDOUT, CURLE_GOT_NOTHING,
        CURLE_SEND_ERROR, CURLE_RECV_ERROR, CURLE_PARTIAL_FILE];
      Result.ErrorCode := 'transport_' + IntToStr(Ord(Res));
    end
    else if Transfer.TooLarge then
      Result.ErrorCode := 'response_too_large'
    else if Status <> 200 then
    begin
      Result.Retryable := (Status = 408) or (Status = 429) or (Status = 502) or
        (Status = 503) or (Status = 504);
      Result.ErrorCode := 'http_' + IntToStr(Status);
    end;
  finally
    curl_slist_free_all(Headers);
  end;
end;

initialization
  CurlStatus := curl_global_init(CURL_GLOBAL_DEFAULT);

finalization
  if CurlStatus = CURLE_OK then curl_global_cleanup;

end.
