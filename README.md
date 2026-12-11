# pas-otlp

A Free Pascal tracing library for exporting spans over OTLP/HTTP JSON.
It uses the standard Free Pascal JSON and libcurl units. Use Free Pascal 3.2.2
or newer and a libcurl build with an asynchronous DNS resolver.

Set `OTEL_EXPORTER_OTLP_ENDPOINT` to an HTTP or HTTPS base URL.
The exporter appends `/v1/traces`. Use `OTEL_RESOURCE_ATTRIBUTES` for
comma-separated resource attributes such as `service.name=example`.
Percent-encode commas or equals signs in keys and values. HTTPS verifies the
certificate and hostname by default. Setting `OTEL_EXPORTER_OTLP_INSECURE=true`
disables HTTPS verification for that exporter.

```pascal
uses OtlpTracing;

var Tracer: TOtlpTracer;
    Span: TOtlpSpan;
begin
  Tracer := TOtlpTracer.Create(TOtlpOptions.FromEnvironment, 'example', nil);
  try
    Span := Tracer.StartRoot('compute');
    try
      if Span <> nil then Span.SetStatus(ssOK);
    finally
      Span.Free;
    end;
  finally
    Tracer.Free;
  end;
end.
```

In Unix applications, put `cthreads` first in the program's uses clause.
End spans on the thread that started them and in reverse nesting order.
`OtlpContext` reads and writes W3C context via HTTP headers and JSON text maps.
Use links to preserve causality across independently scoped background work.

Span recording and queues are bounded. The exporter batches completed spans
on its worker thread and retries transient failures within a fixed deadline.
Shut down application workers and end outstanding spans before freeing the
tracer. The exporter then attempts a bounded queue drain.

Run the standalone suite from the repository root.

```sh
mkdir -p build
fpc -Fu. -FUbuild -FEbuild tests/tracingtests.lpr
python3 tests/http_fixture.py ./build/tracingtests
```
