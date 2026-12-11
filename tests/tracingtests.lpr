program TracingTests;

{$mode objfpc}{$H+}

uses
  {$IFDEF UNIX} cthreads, {$ENDIF}
  Classes, SysUtils, OtlpContext, OtlpTracing;

const
  RemoteTraceID = '00112233445566778899aabbccddeeff';
  RemoteSpanID = '8899aabbccddeeff';

procedure Check(Condition: Boolean; const Reason: string);
begin
  if not Condition then raise Exception.Create(Reason);
end;

procedure CheckCarrier;
var
  Context, RoundTrip: TTraceContext;
  Headers: TStringList;
begin
  Context := ExtractTraceContext('00-' + RemoteTraceID + '-' + RemoteSpanID + '-01',
    'vendor=sample', 'locale=en');
  Check(Context.IsValid and Context.IsSampled, 'valid sampled context');
  RoundTrip := DecodeTraceCarrier(EncodeTraceCarrier(Context));
  Check((RoundTrip.TraceID = RemoteTraceID) and (RoundTrip.SpanID = RemoteSpanID) and
    (RoundTrip.TraceState = Context.TraceState) and (RoundTrip.Baggage = Context.Baggage),
    'JSON carrier round trip');
  Headers := TStringList.Create;
  try
    InjectTraceHeaders(Context, Headers);
    Check(ExtractTraceHeaders(Headers).SpanID = RemoteSpanID, 'HTTP carrier round trip');
    Headers.Add('TRACEPARENT: 00-' + RemoteTraceID + '-' + RemoteSpanID + '-01');
    Check(not ExtractTraceHeaders(Headers).IsValid, 'ambiguous HTTP parent rejected');
  finally
    Headers.Free;
  end;
  Check(not DecodeTraceCarrier('{').IsValid, 'malformed JSON ignored');
  Check(not ExtractTraceContext('00-' + StringOfChar('0', 32) + '-' + RemoteSpanID +
    '-01', '', '').IsValid, 'zero trace ID rejected');
  Context := ExtractTraceContext('00-' + RemoteTraceID + '-' + RemoteSpanID + '-00',
    'vendor=test'#13#10'fake: bad', '');
  Check(Context.IsValid and not Context.IsSampled and (Context.TraceState = ''),
    'unsampled parent propagates and unsafe optional headers are omitted');
end;

procedure ExportExample(const Endpoint: string);
var
  Options: TOtlpOptions;
  Tracer: TOtlpTracer;
  Resource: TStringList;
  Root, Span: TOtlpSpan;
  Parent, Saved: TTraceContext;
  I: Integer;
begin
  Resource := TStringList.Create;
  try
    Resource.Values['service.name'] := 'default';
    Options := TOtlpOptions.FromEnvironment;
    Options.Endpoint := Endpoint;
    Tracer := TOtlpTracer.Create(Options, 'integration-test', Resource);
    try
      Parent := ExtractTraceContext('00-' + RemoteTraceID + '-' + RemoteSpanID + '-01', '', '');
      Root := Tracer.StartSpan('GET /sample', skServer, Parent);
      try
        Saved := Root.Context;
        Check(Saved.TraceID = RemoteTraceID, 'server continues incoming trace');
        for I := 1 to OTLP_SCOPE_SPANS + 80 do
        begin
          Span := StartChildSpan('outbound', skClient);
          try
            Span.AddAttribute('http.response.status_code', 200);
            Span.SetStatus(ssOK);
          finally
            Span.Free;
          end;
        end;
        Check(CurrentTraceContext.SpanID = Saved.SpanID, 'nested scopes restored');
      finally
        Root.Free;
      end;
      Check(not CurrentTraceContext.IsValid, 'outer scope ended');
      Root := Tracer.StartRoot('consume sample', skConsumer);
      try
        Root.AddLink(Parent);
        Check(Root.Context.TraceID <> Parent.TraceID, 'consumer has independent trace');
      finally
        Root.Free;
      end;
      Tracer.Shutdown;
    finally
      Tracer.Free;
    end;
  finally
    Resource.Free;
  end;
end;

begin
  CheckCarrier;
  if ParamCount > 0 then ExportExample(ParamStr(1));
  WriteLn('Tracing tests passed');
end.
