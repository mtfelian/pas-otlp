unit OtlpContext;

{$mode objfpc}{$H+}
{$modeswitch advancedrecords}

interface

uses Classes;

type
  // Value carried across request and message boundaries. IDs are lowercase
  // hexadecimal strings, and Flags holds the W3C trace flags byte.
  TTraceContext = record
    TraceID, SpanID, TraceState, Baggage: string;
    Flags: Byte;

    // Check that both IDs are nonzero and have the expected hex lengths.
    function IsValid: Boolean;

    // Report whether the sampled flag is set.
    function IsSampled: Boolean;
  end;

// An invalid traceparent yields an empty context. Optional fields are bounded
// and accept printable ASCII plus horizontal tabs.
function ExtractTraceContext(const TraceParent, TraceState, Baggage: string): TTraceContext;

// Read case-insensitive HTTP header lines and reject duplicate traceparent fields.
function ExtractTraceHeaders(Headers: TStrings): TTraceContext;

// Append W3C headers for a valid context. The caller owns the header list.
procedure InjectTraceHeaders(const Context: TTraceContext; Headers: TStrings);

// Read a JSON header map from message metadata. Malformed carriers yield
// an empty context.
function DecodeTraceCarrier(const Carrier: string): TTraceContext;

// Write a JSON header map for message metadata. Invalid contexts and carriers
// that exceed the size limit produce an empty string.
function EncodeTraceCarrier(const Context: TTraceContext): string;

// Generate a 32-character lowercase hexadecimal trace ID.
function NewTraceID: string;

// Generate a 16-character lowercase hexadecimal span ID.
function NewSpanID: string;

implementation

uses SysUtils, StrUtils, fpjson, jsonparser;

const
  MAX_TRACESTATE = 512;
  MAX_BAGGAGE = 4096;
  MAX_CARRIER = 8192;

function ValidID(const Value: string; Size: Integer): Boolean;
var
  C: Char;
  NonZero: Boolean;
begin
  if Length(Value) <> Size then Exit(False);
  NonZero := False;
  for C in Value do
  begin
    if not (C in ['0'..'9', 'a'..'f']) then Exit(False);
    if C <> '0' then NonZero := True;
  end;
  Result := NonZero;
end;

function TTraceContext.IsValid: Boolean;
begin
  Result := ValidID(TraceID, 32) and ValidID(SpanID, 16);
end;

function TTraceContext.IsSampled: Boolean;
begin
  Result := (Flags and 1) <> 0;
end;

function SafeHeader(const Value: string; Limit: Integer): string;
var C: Char;
begin
  if Length(Value) > Limit then Exit('');
  for C in Value do
    if not (C in [#9, #32..#126]) then Exit('');
  Result := Trim(Value);
end;

function ExtractTraceContext(const TraceParent, TraceState, Baggage: string): TTraceContext;
var Value: string; Version, Flags: Integer;
begin
  Result := Default(TTraceContext);
  Value := SafeHeader(TraceParent, MAX_TRACESTATE);
  if (Length(Value) < 55) or (Value[3] <> '-') or (Value[36] <> '-') or
    (Value[53] <> '-') then Exit;
  if (Copy(Value, 1, 2) <> LowerCase(Copy(Value, 1, 2))) or
    (Copy(Value, 54, 2) <> LowerCase(Copy(Value, 54, 2))) then Exit;
  if not TryStrToInt('$' + Copy(Value, 1, 2), Version) or
    not TryStrToInt('$' + Copy(Value, 54, 2), Flags) then Exit;
  // Newer versions can extend the version 00 fields after a separator.
  if (Version = 255) or ((Version = 0) and (Length(Value) <> 55)) or
    ((Length(Value) > 55) and (Value[56] <> '-')) then Exit;
  Result.TraceID := Copy(Value, 4, 32);
  Result.SpanID := Copy(Value, 37, 16);
  if not Result.IsValid then
  begin
    Result := Default(TTraceContext);
    Exit;
  end;
  Result.Flags := Flags;
  Result.TraceState := SafeHeader(TraceState, MAX_TRACESTATE);
  Result.Baggage := SafeHeader(Baggage, MAX_BAGGAGE);
end;

function ExtractTraceHeaders(Headers: TStrings): TTraceContext;
var
  Line, Key, Value, Parent, State, Baggage: string;
  I, Delimiter: Integer;
  HasParent: Boolean;
begin
  Result := Default(TTraceContext);
  if Headers = nil then Exit;
  Parent := '';
  State := '';
  Baggage := '';
  HasParent := False;
  for I := 0 to Headers.Count - 1 do
  begin
    Line := Headers[I];
    Delimiter := Pos(':', Line);
    if Delimiter = 0 then Continue;
    Key := LowerCase(Trim(Copy(Line, 1, Delimiter - 1)));
    Value := Trim(Copy(Line, Delimiter + 1, MaxInt));
    if Key = 'traceparent' then
    begin
      if HasParent then Exit;
      Parent := Value;
      HasParent := True;
    end
    else if Key = 'tracestate' then
    begin
      if State <> '' then State := State + ',';
      State := State + Value;
    end
    else if Key = 'baggage' then
    begin
      if Baggage <> '' then Baggage := Baggage + ',';
      Baggage := Baggage + Value;
    end;
  end;
  Result := ExtractTraceContext(Parent, State, Baggage);
end;

function ParentValue(const Context: TTraceContext): string;
begin
  Result := '00-' + Context.TraceID + '-' + Context.SpanID + '-' +
    LowerCase(IntToHex(Context.Flags, 2));
end;

procedure InjectTraceHeaders(const Context: TTraceContext; Headers: TStrings);
var State, Baggage: string;
begin
  if not Context.IsValid then Exit;
  Headers.Add('traceparent: ' + ParentValue(Context));
  State := SafeHeader(Context.TraceState, MAX_TRACESTATE);
  if State <> '' then Headers.Add('tracestate: ' + State);
  Baggage := SafeHeader(Context.Baggage, MAX_BAGGAGE);
  if Baggage <> '' then Headers.Add('baggage: ' + Baggage);
end;

function DecodeTraceCarrier(const Carrier: string): TTraceContext;
var Data: TJSONData; Obj: TJSONObject;
begin
  Result := Default(TTraceContext);
  if (Carrier = '') or (Length(Carrier) > MAX_CARRIER) then Exit;
  Data := nil;
  try
    try
      Data := GetJSON(Carrier);
      if not (Data is TJSONObject) then Exit;
      Obj := TJSONObject(Data);
      Result := ExtractTraceContext(Obj.Get('traceparent', ''),
        Obj.Get('tracestate', ''), Obj.Get('baggage', ''));
    except
      on E: Exception do Exit;
    end;
  finally
    Data.Free;
  end;
end;

function EncodeTraceCarrier(const Context: TTraceContext): string;
var Data: TJSONObject; State, Baggage: string;
begin
  Result := '';
  if not Context.IsValid then Exit;
  Data := TJSONObject.Create;
  try
    Data.Add('traceparent', ParentValue(Context));
    State := SafeHeader(Context.TraceState, MAX_TRACESTATE);
    if State <> '' then Data.Add('tracestate', State);
    Baggage := SafeHeader(Context.Baggage, MAX_BAGGAGE);
    if Baggage <> '' then Data.Add('baggage', Baggage);
    Result := Data.AsJSON;
    if Length(Result) > MAX_CARRIER then Result := '';
  finally
    Data.Free;
  end;
end;

function NewTraceID: string;
var ID: TGUID; Value: string;
begin
  if CreateGUID(ID) <> 0 then Exit('');
  Value := LowerCase(GUIDToString(ID));
  Result := DelChars(DelChars(DelChars(Value, '{'), '}'), '-');
end;

function NewSpanID: string;
begin
  // The final eight UUID bytes are independent of the version nibble.
  Result := Copy(NewTraceID, 17, 16);
end;

end.
