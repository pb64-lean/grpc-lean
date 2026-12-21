module

public import Grpc.Framing
public import Grpc.Protocol
public import Grpc.Server
public import Http2.Header

public section

namespace Grpc
namespace Http2
namespace Transport

/-- Application-level result of validating and resolving request headers.
This contains no compression or frame state; the connection owner performs all
HTTP/2 output transitions after the decision is known. -/
inductive RequestPreflightDecision where
  | accept (entry : MethodEntry) (preflight : Headers.RequestPreflight)
  | rejectGrpc (status : Status)
  | rejectHttp (statusCode : String)

/-- Validate request headers and resolve their method without performing an
HTTP/2 output transition. -/
def preflightRequest (registry : Registry) (metadata : _root_.Http2.Headers) :
    RequestPreflightDecision :=
  match Headers.validateRequestHeaderPreflight metadata with
  | .unsupportedContentType => .rejectHttp "415"
  | .reject status => .rejectGrpc status
  | .accept preflight =>
      match registry.findEntry? preflight.method with
      | some entry => .accept entry preflight
      | none => .rejectGrpc
          (Status.unimplemented s!"unknown gRPC method {preflight.method.path}")

end Transport
end Http2
end Grpc
