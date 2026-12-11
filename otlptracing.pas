unit OtlpTracing;

{$mode objfpc}{$H+}
{$modeswitch advancedrecords}

interface

uses Classes, SysUtils, SyncObjs, fpjson, OtlpContext, OtlpHttp;

const
  OTLP_QUEUE_SPANS = 2048;
  OTLP_BATCH_SPANS = 128;
  OTLP_BATCH_BYTES = 512 * 1024;
  OTLP_SCOPE_SPANS = 256;

type
  // The ordinals of these enums are the corresponding OTLP wire values.
  TSpanKind = (skUnspecified, skInternal, skServer, skClient, skProducer, skConsumer);
  TSpanStatus = (ssUnset, ssOK, ssError);

  // Reports run on the exporter worker or synchronously during construction.
  // Count is the number of accepted spans on success or lost spans on failure.
  // A retry or warning may report zero. Return promptly from the callback.
  TExportReport = procedure(const Code: string; Count: QWord; Failed: Boolean) of object;

  TOtlpOptions = record
    // An empty endpoint disables export. Insecure skips HTTPS verification.
    Endpoint: string;
    Insecure: Boolean;

    // Read OTEL_EXPORTER_OTLP_ENDPOINT and OTEL_EXPORTER_OTLP_INSECURE.
    // The insecure setting accepts true or false, with false as the default.
    class function FromEnvironment: TOtlpOptions; static;
  end;
  TOtlpTracer = class;

  // The caller owns the span and ends it by freeing it. Free spans on the
  // thread that started them, in reverse order, while the tracer is alive.
  TOtlpSpan = class
  private
    FTracer: TOtlpTracer;
    FPrevious, FOperation: TOtlpSpan;
    FContext: TTraceContext;
    FStartTick, FStartUnix: QWord;
    FProduced: Integer;
    FRecording: Boolean;
    FData: TJSONObject;
    FAttributes, FLinks: TJSONArray;
    procedure AddValue(const Name: string; Value: TJSONData);
  public
    // End the span, queue it if recording, and restore the previous active span.
    destructor Destroy; override;

    // Set a string attribute, replacing any value for the same key. Values
    // longer than 256 bytes are ignored.
    procedure AddAttribute(const Name, Value: string); overload;

    // Set a signed 64-bit integer attribute, replacing any value for the same key.
    procedure AddAttribute(const Name: string; Value: Int64); overload;

    // Use a link to record causality across independently scoped traces.
    procedure AddLink(const Context: TTraceContext);

    // Set the span outcome. ssUnset clears an earlier status.
    procedure SetStatus(Status: TSpanStatus);

    // Context value for propagation, parent selection, or links.
    property Context: TTraceContext read FContext;
  end;

  // A single worker owns HTTP delivery. When the queue is full, completed
  // spans are dropped so producers can keep working during receiver outages.
  TOtlpTracer = class(TThread)
  private
    FLock: TCriticalSection;
    FWake: TEvent;
    FURL, FPrefix: string;
    FInsecure: Boolean;
    FReport: TExportReport;
    FQueue: array[0..OTLP_QUEUE_SPANS - 1] of RawByteString;
    FHead, FCount: Integer;
    FDropped: QWord;
    FStopAt: QWord;
    FStarted: Boolean;
    procedure Submit(const Data: RawByteString);
    procedure Notify(const Code: string; Count: QWord; Failed: Boolean);
    function Cancelled: Boolean;
    function Deadline: QWord;
    function TakeBatch(out Body: RawByteString): Integer;
    procedure SendBatch(Client: TOtlpHttpClient; const Body: RawByteString; Count: Integer);
  protected
    // Run the background export loop and report work dropped at shutdown.
    procedure Execute; override;
  public
    // DefaultResource supplies name=value pairs. Environment attributes are
    // applied at construction and take precedence over matching defaults.
    constructor Create(const Options: TOtlpOptions; const ScopeName: string;
      DefaultResource: TStrings; Report: TExportReport = nil);

    // Shut down the worker and release the exporter. End outstanding spans first.
    destructor Destroy; override;

    // End outstanding spans first. Shutdown closes queue admission, allows a
    // bounded drain, and waits for the worker. Destruction calls it as well.
    procedure Shutdown;

    // Start from an explicit parent or create a fresh root with an empty
    // parent. The returned span is active on this thread until it is freed.
    // A disabled tracer returns nil.
    function StartSpan(const Name: string; Kind: TSpanKind;
      const Parent: TTraceContext): TOtlpSpan;

    // Start an independent trace on this thread. The caller owns the span.
    function StartRoot(const Name: string; Kind: TSpanKind = skInternal): TOtlpSpan;
  end;

// Borrow the active span on this thread, or return nil if none is active.
function CurrentSpan: TOtlpSpan;

// Copy the active context for propagation or asynchronous handoff.
function CurrentTraceContext: TTraceContext;

// Inherit the active context. Returns nil when the thread has no active span.
function StartChildSpan(const Name: string; Kind: TSpanKind = skInternal): TOtlpSpan;

implementation

uses DateUtils, Math, StrUtils, jsonparser;

const
  FLUSH_MS = 1000;
  EXPORT_MS = 10000;
  SHUTDOWN_MS = 5000;
  RESOURCE_LIMIT = 32;
  MAX_ATTRIBUTE_VALUE = 256;
  MAX_SPAN_BYTES = 16384;
  PACKET_SUFFIX = ']}]}]}';

threadvar
  ActiveSpan: TOtlpSpan;

class function TOtlpOptions.FromEnvironment: TOtlpOptions;
var InsecureValue: string;
begin
  Result.Endpoint := Trim(GetEnvironmentVariable('OTEL_EXPORTER_OTLP_ENDPOINT'));
  InsecureValue := Trim(GetEnvironmentVariable('OTEL_EXPORTER_OTLP_INSECURE'));
  Result.Insecure := SameText(InsecureValue, 'true');
  if (InsecureValue <> '') and not Result.Insecure and not SameText(InsecureValue, 'false') then
    raise EArgumentException.Create('Invalid OTLP insecure option');
end;

function CurrentSpan: TOtlpSpan;
begin
  Result := ActiveSpan;
end;

function CurrentTraceContext: TTraceContext;
begin
  if ActiveSpan = nil then Result := Default(TTraceContext)
  else Result := ActiveSpan.Context;
end;

function StartChildSpan(const Name: string; Kind: TSpanKind): TOtlpSpan;
begin
  if ActiveSpan = nil then Exit(nil);
  Result := ActiveSpan.FTracer.StartSpan(Name, Kind, ActiveSpan.Context);
end;

function UTCNanoseconds: QWord;
var Timestamp: TDateTime;
begin
  Timestamp := Now;
  Result := QWord(DateTimeToUnix(Timestamp, False)) * 1000000000 +
    QWord(MilliSecondOf(Timestamp)) * 1000000;
end;

function KeyValue(const Key: string; Value: TJSONData): TJSONObject;
begin
  Result := TJSONObject.Create(['key', Key, 'value', Value]);
end;

procedure TOtlpSpan.AddValue(const Name: string; Value: TJSONData);
var I: Integer;
begin
  if not FRecording or (Name = '') or (Length(Name) > 128) then
  begin
    Value.Free;
    Exit;
  end;
  for I := 0 to FAttributes.Count - 1 do
    if FAttributes.Objects[I].Get('key', '') = Name then
    begin
      FAttributes.Delete(I);
      Break;
    end;
  if FAttributes.Count < 16 then FAttributes.Add(KeyValue(Name, Value))
  else Value.Free;
end;

procedure TOtlpSpan.AddAttribute(const Name, Value: string);
begin
  if FRecording and (Length(Value) <= MAX_ATTRIBUTE_VALUE) then
    AddValue(Name, TJSONObject.Create(['stringValue', Value]));
end;

procedure TOtlpSpan.AddAttribute(const Name: string; Value: Int64);
begin
  if FRecording then AddValue(Name, TJSONObject.Create(['intValue', IntToStr(Value)]));
end;

procedure TOtlpSpan.AddLink(const Context: TTraceContext);
begin
  if FRecording and (FLinks.Count < 8) and Context.IsValid then
    FLinks.Add(TJSONObject.Create(['traceId', Context.TraceID, 'spanId', Context.SpanID,
      'flags', Integer(Context.Flags)]));
end;

procedure TOtlpSpan.SetStatus(Status: TSpanStatus);
begin
  if not FRecording then Exit;
  FData.Delete('status');
  if Status <> ssUnset then
    FData.Add('status', TJSONObject.Create(['code', Ord(Status)]));
end;

destructor TOtlpSpan.Destroy;
begin
  if ActiveSpan = Self then ActiveSpan := FPrevious;
  try
    if FRecording and (FData <> nil) then
    begin
      // Combine the wall-clock start with monotonic elapsed time so a clock
      // adjustment during the span cannot move its end before its start.
      FData.Add('endTimeUnixNano', UIntToStr(FStartUnix + (GetTickCount64 - FStartTick) * 1000000));
      FTracer.Submit(FData.AsJSON);
    end;
  finally
    FData.Free;
    inherited Destroy;
  end;
end;

function PercentDecode(const Value: string): string;
var I, Code: Integer;
begin
  Result := '';
  I := 1;
  while I <= Length(Value) do
  begin
    if Value[I] = '%' then
    begin
      if (I + 2 > Length(Value)) or not TryStrToInt('$' + Copy(Value, I + 1, 2), Code) then
        raise EArgumentException.Create('Invalid attribute escaping');
      Result := Result + Chr(Code);
      Inc(I, 3);
    end
    else
    begin
      Result := Result + Value[I];
      Inc(I);
    end;
  end;
end;

function ResourcePrefix(const ScopeName: string; Defaults: TStrings;
  out InvalidEnvironment: Boolean): string;
var
  Pairs, Environment: TStringList;
  Parsed: TJSONObject;
  Attributes: TJSONArray;
  Raw, Pair, Key, Value: string;
  I, Delimiter: Integer;
begin
  InvalidEnvironment := False;
  Pairs := TStringList.Create;
  Environment := TStringList.Create;
  Parsed := nil;
  try
    Pairs.CaseSensitive := True;
    if Defaults <> nil then Pairs.Assign(Defaults);
    Raw := GetEnvironmentVariable('OTEL_RESOURCE_ATTRIBUTES');
    try
      if Length(Raw) > 8192 then raise EArgumentException.Create('Resource attributes are too long');
      Environment.StrictDelimiter := True;
      Environment.Delimiter := ',';
      Environment.QuoteChar := #0;
      Environment.DelimitedText := Raw;
      if Environment.Count > RESOURCE_LIMIT then raise EArgumentException.Create('Too many resource attributes');
      Parsed := TJSONObject.Create;
      for Pair in Environment do
      begin
        Delimiter := Pos('=', Pair);
        if (Delimiter <= 1) or (PosEx('=', Pair, Delimiter + 1) > 0) then
          raise EArgumentException.Create('Expected a resource key and value');
        Key := PercentDecode(Trim(Copy(Pair, 1, Delimiter - 1)));
        Value := PercentDecode(Trim(Copy(Pair, Delimiter + 1, MaxInt)));
        if (Key = '') or (Length(Key) > 128) or (Length(Value) > MAX_ATTRIBUTE_VALUE) then
          raise EArgumentException.Create('Invalid resource key or value length');
        Parsed.Delete(Key);
        Parsed.Add(Key, Value);
      end;
    except
      on E: EArgumentException do
      begin
        // Keep the defaults if any part of the environment list is malformed.
        InvalidEnvironment := True;
        FreeAndNil(Parsed);
      end;
    end;
    Attributes := TJSONArray.Create;
    try
      for I := 0 to Min(Pairs.Count, RESOURCE_LIMIT) - 1 do
      begin
        Key := Pairs.Names[I];
        Value := Pairs.ValueFromIndex[I];
        if (Key = '') or (Length(Key) > 128) or (Length(Value) > MAX_ATTRIBUTE_VALUE) or
          ((Parsed <> nil) and (Parsed.IndexOfName(Key) >= 0)) then Continue;
        Attributes.Add(KeyValue(Key, TJSONObject.Create(['stringValue', Value])));
      end;
      if Parsed <> nil then
        for I := 0 to Parsed.Count - 1 do
          Attributes.Add(KeyValue(Parsed.Names[I], TJSONObject.Create(['stringValue', Parsed.Items[I].AsString])));
      Result := '{"resourceSpans":[{"resource":{"attributes":' + Attributes.AsJSON + '}';
    finally
      Attributes.Free;
    end;
    FreeAndNil(Parsed);
    Parsed := TJSONObject.Create(['name', Copy(ScopeName, 1, 128)]);
    Result := Result + ',"scopeSpans":[{"scope":' + Parsed.AsJSON + ',"spans":[';
  finally
    Parsed.Free;
    Environment.Free;
    Pairs.Free;
  end;
end;

constructor TOtlpTracer.Create(const Options: TOtlpOptions; const ScopeName: string;
  DefaultResource: TStrings; Report: TExportReport);
var InvalidEnvironment: Boolean;
begin
  inherited Create(True);
  FReport := Report;
  FURL := TraceEndpoint(Options.Endpoint);
  FInsecure := Options.Insecure;
  FLock := TCriticalSection.Create;
  FWake := TEvent.Create(nil, False, False, '');
  if FURL <> '' then
  begin
    FPrefix := ResourcePrefix(ScopeName, DefaultResource, InvalidEnvironment);
    if InvalidEnvironment then Notify('invalid_resource_attributes', 0, True);
  end;
  Start;
  FStarted := True;
end;

destructor TOtlpTracer.Destroy;
begin
  Shutdown;
  FWake.Free;
  FLock.Free;
  inherited Destroy;
end;

procedure TOtlpTracer.Shutdown;
begin
  if not FStarted then Exit;
  FLock.Enter;
  try
    if FStopAt = 0 then FStopAt := GetTickCount64 + SHUTDOWN_MS;
  finally
    FLock.Leave;
  end;
  FWake.SetEvent;
  WaitFor;
  FStarted := False;
end;

function TOtlpTracer.StartRoot(const Name: string; Kind: TSpanKind): TOtlpSpan;
begin
  Result := StartSpan(Name, Kind, Default(TTraceContext));
end;

function TOtlpTracer.StartSpan(const Name: string; Kind: TSpanKind;
  const Parent: TTraceContext): TOtlpSpan;
var Span: TOtlpSpan; RemoteParent: Boolean;
begin
  Result := nil;
  if (FURL = '') or Terminated then Exit;
  Span := TOtlpSpan.Create;
  try
    Span.FTracer := Self;
    Span.FPrevious := ActiveSpan;
    Span.FOperation := Span;
    RemoteParent := Parent.IsValid;
    if RemoteParent then
    begin
      Span.FContext := Parent;
      if (ActiveSpan <> nil) and (ActiveSpan.FTracer = Self) and
        (ActiveSpan.Context.TraceID = Parent.TraceID) then
        Span.FOperation := ActiveSpan.FOperation;
    end
    else
    begin
      Span.FContext.TraceID := NewTraceID;
      Span.FContext.Flags := 1;
      Span.FContext.TraceState := Parent.TraceState;
      Span.FContext.Baggage := Parent.Baggage;
    end;
    // Each local operation shares a recording budget. Beyond that budget,
    // a child keeps the inherited context so propagation can continue.
    if Span.FOperation.FProduced < OTLP_SCOPE_SPANS then
    begin
      Inc(Span.FOperation.FProduced);
      Span.FContext.SpanID := NewSpanID;
      Span.FRecording := Span.FContext.IsValid and Span.FContext.IsSampled;
    end;
    if Span.FRecording then
    begin
      Span.FStartTick := GetTickCount64;
      Span.FStartUnix := UTCNanoseconds;
      Span.FData := TJSONObject.Create(['traceId', Span.Context.TraceID,
        'spanId', Span.Context.SpanID, 'flags', Integer(Span.Context.Flags),
        'name', Copy(Name, 1, 128), 'kind', Ord(Kind),
        'startTimeUnixNano', UIntToStr(Span.FStartUnix)]);
      if RemoteParent then Span.FData.Add('parentSpanId', Parent.SpanID);
      if Span.Context.TraceState <> '' then Span.FData.Add('traceState', Span.Context.TraceState);
      Span.FAttributes := TJSONArray.Create;
      Span.FData.Add('attributes', Span.FAttributes);
      Span.FLinks := TJSONArray.Create;
      Span.FData.Add('links', Span.FLinks);
    end;
    ActiveSpan := Span;
    Result := Span;
    Span := nil;
  finally
    Span.Free;
  end;
end;

procedure TOtlpTracer.Submit(const Data: RawByteString);
var Wake: Boolean;
begin
  Wake := False;
  FLock.Enter;
  try
    if (FStopAt <> 0) or (FCount = OTLP_QUEUE_SPANS) or (Length(Data) > MAX_SPAN_BYTES) then
      Inc(FDropped)
    else
    begin
      FQueue[(FHead + FCount) mod OTLP_QUEUE_SPANS] := Data;
      Inc(FCount);
      Wake := FCount = OTLP_BATCH_SPANS;
    end;
  finally
    FLock.Leave;
  end;
  if Wake then FWake.SetEvent;
end;

procedure TOtlpTracer.Notify(const Code: string; Count: QWord; Failed: Boolean);
begin
  if not Assigned(FReport) then Exit;
  try
    FReport(Code, Count, Failed);
  except
    // Delivery diagnostics are best effort.
  end;
end;

function TOtlpTracer.Deadline: QWord;
begin
  FLock.Enter;
  try Result := FStopAt; finally FLock.Leave; end;
end;

function TOtlpTracer.Cancelled: Boolean;
var StopAt: QWord;
begin
  StopAt := Deadline;
  Result := (StopAt <> 0) and (GetTickCount64 >= StopAt);
end;

function TOtlpTracer.TakeBatch(out Body: RawByteString): Integer;
var Dropped: QWord;
begin
  Body := FPrefix;
  Result := 0;
  FLock.Enter;
  try
    Dropped := FDropped;
    FDropped := 0;
    // Leave the next span queued if it would exceed the request byte limit,
    // including the closing JSON delimiters.
    while (Result < OTLP_BATCH_SPANS) and (FCount > 0) do
    begin
      if Length(Body) + 1 + Length(FQueue[FHead]) + Length(PACKET_SUFFIX) > OTLP_BATCH_BYTES then Break;
      if Result > 0 then Body := Body + ',';
      Body := Body + FQueue[FHead];
      FQueue[FHead] := '';
      FHead := (FHead + 1) mod OTLP_QUEUE_SPANS;
      Dec(FCount);
      Inc(Result);
    end;
  finally
    FLock.Leave;
  end;
  if Dropped > 0 then Notify('queue_dropped', Dropped, True);
  Body := Body + PACKET_SUFFIX;
end;

function RejectedSpans(const Response: RawByteString; out HasWarning: Boolean): QWord;
var
  Data, Rejected: TJSONData;
  Partial: TJSONObject;
begin
  Result := 0;
  HasWarning := False;
  if Trim(Response) = '' then Exit;
  Data := GetJSON(Response);
  try
    if not (Data is TJSONObject) then raise EArgumentException.Create('Invalid OTLP response');
    Partial := TJSONObject(Data).Get('partialSuccess', TJSONObject(nil));
    if Partial = nil then Exit;
    HasWarning := Partial.Get('errorMessage', '') <> '';
    Rejected := Partial.Find('rejectedSpans');
    if Rejected <> nil then TryStrToQWord(Rejected.AsString, Result);
  finally
    Data.Free;
  end;
end;

procedure TOtlpTracer.SendBatch(Client: TOtlpHttpClient; const Body: RawByteString; Count: Integer);
var
  Response: TOtlpHttpResponse;
  Expires, StopAt, Tick, Rejected: QWord;
  Delay, Backoff: Cardinal;
  HasWarning: Boolean;
begin
  // All attempts share the batch deadline. Shutdown can shorten it further.
  Expires := GetTickCount64 + EXPORT_MS;
  Backoff := 250;
  Response.ErrorCode := 'deadline';
  repeat
    StopAt := Deadline;
    if StopAt <> 0 then Expires := Min(StopAt, Expires);
    Tick := GetTickCount64;
    if Tick >= Expires then Break;
    Response := Client.Post(FURL, Body, FInsecure, Min(Expires - Tick, QWord(3000)), @Cancelled);
    if Response.ErrorCode = '' then
    begin
      Rejected := RejectedSpans(Response.Body, HasWarning);
      // A partial success is final. Retrying could duplicate accepted spans.
      if (Rejected > 0) or HasWarning then Notify('partial_success', Min(Rejected, QWord(Count)), True)
      else Notify('exported', Count, False);
      Exit;
    end;
    if not Response.Retryable then Break;
    Notify(Response.ErrorCode, 0, True);
    if Response.RetryAfterMS >= 0 then Delay := Response.RetryAfterMS
    else Delay := Backoff + (GetTickCount64 mod (Backoff div 2));
    Backoff := Min(2 * Backoff, 2000);
    Tick := GetTickCount64;
    if (Tick >= Expires) or (Delay >= Expires - Tick) then Break;
    // Use short sleeps so queue notifications cannot bypass Retry-After.
    StopAt := Tick + Delay;
    while (GetTickCount64 < StopAt) and not Cancelled do
      Sleep(Min(25, Delay));
  until False;
  Notify(Response.ErrorCode, Count, True);
end;

procedure TOtlpTracer.Execute;
var Client: TOtlpHttpClient; Body: RawByteString; Count: Integer; Dropped: QWord;
begin
  if Terminated or (FURL = '') then Exit;
  Client := nil;
  try
    try
      Client := TOtlpHttpClient.Create;
    except
      Notify('http_init_failed', 0, True);
      Terminate;
      Exit;
    end;
    repeat
      FWake.WaitFor(FLUSH_MS);
      while not Cancelled do
      begin
        Count := TakeBatch(Body);
        if Count = 0 then Break;
        try
          SendBatch(Client, Body, Count);
        except
          Notify('export_failed', Count, True);
        end;
      end;
    until Deadline <> 0;
    FLock.Enter;
    try
      Dropped := FCount + FDropped;
      while FCount > 0 do
      begin
        FQueue[FHead] := '';
        FHead := (FHead + 1) mod OTLP_QUEUE_SPANS;
        Dec(FCount);
      end;
      FDropped := 0;
    finally
      FLock.Leave;
    end;
    if Dropped > 0 then Notify('shutdown_dropped', Dropped, True);
  finally
    Client.Free;
  end;
end;

end.
