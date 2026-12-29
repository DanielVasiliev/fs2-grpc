/*
 * Copyright (c) 2018 Gary Coady / Fs2 Grpc Developers
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to
 * use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
 * the Software, and to permit persons to whom the Software is furnished to do so,
 * subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
 * FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
 * COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
 * IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
 * CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */

package fs2.grpc.e2e.otel4s

import cats.effect.std.Dispatcher
import cats.effect.{IO, Resource}
import fs2.Stream
import fs2.grpc.client.ClientOptions
import fs2.grpc.otel4s.trace.{TraceClientAspect, TraceServiceAspect}
import fs2.grpc.server.ServerOptions
import fs2.grpc.syntax.all._
import hello.world.test_service.{TestRequest, TestResponse, TestServiceFs2Grpc, TestServiceGrpc}
import io.grpc.Metadata
import io.grpc.inprocess.{InProcessChannelBuilder, InProcessServerBuilder}
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import io.opentelemetry.sdk.trace.data.SpanData
import munit.CatsEffectSuite
import org.http4s.{Header, HttpApp, Request, Response, Status, Uri}
import org.http4s.otel4s.middleware.trace.redact.{PathRedactor, QueryRedactor}
import org.http4s.otel4s.middleware.trace.server.{ServerMiddleware, ServerSpanDataProvider}
import org.typelevel.ci.CIString
import org.typelevel.otel4s.oteljava.testkit.OtelJavaTestkit
import org.typelevel.otel4s.trace.{Tracer, TracerProvider}

import scala.concurrent.duration._

/** A REST service receives a request that carries a trace id and calls a gRPC service. The trace of the caller must
  * continue into the gRPC service.
  *
  * The services have separate telemetry, as if they ran in different processes, so the trace context can only get from
  * one to the other via the gRPC metadata.
  */
class RestToGrpcSuite extends CatsEffectSuite {

  private val traceId = "0af7651916cd43dd8448eb211c80319c"
  private val callerSpanId = "b7ad6b7169203331"
  private val traceparent = s"00-$traceId-$callerSpanId-01"

  services.test("continue the trace of a REST request in a unary gRPC call") { services =>
    services.get("/unary") >> services.assertSingleTrace(TestServiceGrpc.METHOD_NO_STREAMING.getFullMethodName)
  }

  services.test("continue the trace of a REST request in a streaming gRPC call") { services =>
    services.get("/streaming") >> services.assertSingleTrace(
      TestServiceGrpc.METHOD_SERVER_STREAMING.getFullMethodName
    )
  }

  services.test("continue the trace when the REST service forwards the request headers as metadata") { services =>
    services.get("/forward-headers") >> services.assertSingleTrace(
      TestServiceGrpc.METHOD_NO_STREAMING.getFullMethodName
    )
  }

  private final class Services(
      rest: HttpApp[IO],
      restTelemetry: OtelJavaTestkit[IO],
      grpcTelemetry: OtelJavaTestkit[IO]
  ) {

    def get(path: String): IO[Unit] =
      rest
        .run(Request[IO](uri = Uri.unsafeFromString(path)).putHeaders(Header.Raw(CIString("traceparent"), traceparent)))
        .map(response => assertEquals(response.status, Status.Ok))

    /** caller -> REST server span -> gRPC client span -> gRPC server span -> span created by the gRPC handler */
    def assertSingleTrace(grpcMethod: String): IO[Unit] =
      for {
        restSpans <- restTelemetry.finishedSpans
        grpcSpans <- grpcTelemetry.finishedSpans
      } yield {
        assertEquals(restSpans.size, 2, restSpans)
        assertEquals(grpcSpans.size, 2, grpcSpans)

        val restServer = childOf(callerSpanId, restSpans)
        val grpcClient = childOf(restServer.getSpanId, restSpans)
        val grpcServer = childOf(grpcClient.getSpanId, grpcSpans)
        val grpcHandler = childOf(grpcServer.getSpanId, grpcSpans)

        assertEquals(grpcClient.getName, grpcMethod)
        assertEquals(grpcServer.getName, grpcMethod)
        assertEquals(grpcHandler.getName, "grpc-handler")
        assertEquals((restSpans ++ grpcSpans).map(_.getTraceId).distinct, List(traceId))
      }

    private def childOf(parentSpanId: String, spans: List[SpanData]): SpanData =
      spans.find(_.getParentSpanId == parentSpanId).getOrElse(fail(s"no child of span $parentSpanId in $spans"))
  }

  private lazy val services = ResourceFunFixture(
    for {
      restTelemetry <- telemetry
      grpcTelemetry <- telemetry
      name <- Resource.eval(IO.randomUUID.map(_.toString))
      _ <- grpcService(name, grpcTelemetry.tracerProvider)
      rest <- restService(name, restTelemetry.tracerProvider)
    } yield new Services(rest, restTelemetry, grpcTelemetry)
  )

  private def telemetry: Resource[IO, OtelJavaTestkit[IO]] =
    OtelJavaTestkit.builder[IO].addTextMapPropagators(W3CTraceContextPropagator.getInstance()).build

  private def restService(grpcName: String, provider: TracerProvider[IO]): Resource[IO, HttpApp[IO]] = {
    implicit val tracerProvider: TracerProvider[IO] = provider

    for {
      dispatcher <- Dispatcher.parallel[IO]
      channel <- InProcessChannelBuilder.forName(grpcName).usePlaintext().resourceWithShutdownTimeout[IO](30.seconds)
      aspect <- Resource.eval(TraceClientAspect.create[IO])
      client = TestServiceFs2Grpc.mkClientFull[IO, IO, Metadata](dispatcher, channel, aspect, ClientOptions.default)
      middleware <- Resource.eval(
        ServerMiddleware
          .builder[IO](
            ServerSpanDataProvider.openTelemetry(new PathRedactor.NeverRedact with QueryRedactor.NeverRedact {})
          )
          .build
      )
    } yield middleware.wrapHttpApp(HttpApp[IO] { request =>
      val call = request.uri.path.renderString match {
        case "/unary" => client.noStreaming(TestRequest(), new Metadata()).void
        case "/streaming" => client.serverStreaming(TestRequest(), new Metadata()).compile.drain
        case "/forward-headers" => client.noStreaming(TestRequest(), toMetadata(request)).void
        case path => IO.raiseError(new IllegalArgumentException(s"unexpected path $path"))
      }
      call.as(Response[IO](Status.Ok))
    })
  }

  private def toMetadata(request: Request[IO]): Metadata = {
    val metadata = new Metadata()
    request.headers.headers.foreach { header =>
      metadata.put(Metadata.Key.of(header.name.toString, Metadata.ASCII_STRING_MARSHALLER), header.value)
    }
    metadata
  }

  private def grpcService(name: String, provider: TracerProvider[IO]): Resource[IO, Unit] = {
    implicit val tracerProvider: TracerProvider[IO] = provider

    for {
      dispatcher <- Dispatcher.parallel[IO]
      aspect <- Resource.eval(TraceServiceAspect.create[IO])
      tracer <- Resource.eval(provider.get("grpc-service"))
      service = TestServiceFs2Grpc.serviceFull[IO, IO, Metadata](
        dispatcher,
        new TestService(tracer),
        aspect,
        ServerOptions.default
      )
      server <- InProcessServerBuilder.forName(name).addService(service).resourceWithShutdownTimeout[IO](30.seconds)
      _ <- Resource.eval(IO.delay(server.start()))
    } yield ()
  }

  private class TestService(tracer: Tracer[IO]) extends TestServiceFs2Grpc[IO, Metadata] {
    private val handle: IO[TestResponse] = tracer.span("grpc-handler").surround(IO.pure(TestResponse()))

    def noStreaming(request: TestRequest, ctx: Metadata): IO[TestResponse] = handle

    def clientStreaming(request: Stream[IO, TestRequest], ctx: Metadata): IO[TestResponse] = handle

    def serverStreaming(request: TestRequest, ctx: Metadata): Stream[IO, TestResponse] = Stream.eval(handle)

    def bothStreaming(request: Stream[IO, TestRequest], ctx: Metadata): Stream[IO, TestResponse] = Stream.eval(handle)
  }

}
