package io.chrisdavenport.rediculous

import cats.syntax.all._
import cats.effect._
import munit.CatsEffectSuite
import munit.catseffect._
import scala.concurrent.duration._
import _root_.io.chrisdavenport.whaletail.Docker
import _root_.io.chrisdavenport.whaletail.manager._
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port

class CancellationSpec extends CatsEffectSuite {
  val resource = Docker.default[IO].flatMap(client =>
    WhaleTailContainer.build(client, "redis", "latest".some, Map(6379 -> None), Map.empty, Map.empty)
      .evalTap(
        ReadinessStrategy.checkReadiness(
          client,
          _,
          ReadinessStrategy.LogRegex(".*Ready to accept connections.*\\s".r),
          30.seconds
        )
      )
  ).flatMap(container =>
    for {
      t <- Resource.eval(
        container.ports.get(6379).liftTo[IO](new Throwable("Missing Port"))
      )
      (hostS, portI) = t
      host <- Resource.eval(Host.fromString(hostS).liftTo[IO](new Throwable("Invalid Host")))
      port <- Resource.eval(Port.fromInt(portI).liftTo[IO](new Throwable("Invalid Port")))
    } yield (host, port)
  )
  val redisAddress = UnsafeResourceSuiteLocalDeferredFixture(
      "redisaddress",
      resource
  )
  override def munitFixtures: Seq[IOFixture[_]] = Seq(
    redisAddress
  )

  // Sets a=A and b=B, cancels a GET a on `connection` while its reply is outstanding, then runs GET b on it.
  def getAfterCancel(connection: (Host, Port) => Resource[IO, RedisConnection[IO]]): IO[Either[Throwable, Option[String]]] =
    redisAddress().flatMap{ case (host, port) =>
      val admin = RedisConnection.direct[IO].withHost(host).withPort(port).build
      (admin, connection(host, port)).tupled.use{ case (admin, c) =>
        for {
          _ <- RedisCommands.set[RedisIO]("cancel-a", "A").run(admin)
          _ <- RedisCommands.set[RedisIO]("cancel-b", "B").run(admin)
          _ <- RedisCommands.get[RedisIO]("cancel-a").run(c) // so the next request reuses this socket
          // Stall every client, so the cancelled GET's reply arrives after it is cancelled
          _ <- RedisCommands.clientpause[RedisIO](1000L).run(admin)
          _ <- RedisCommands.get[RedisIO]("cancel-a").run(c).timeout(200.millis).attempt
          _ <- IO.sleep(2.seconds)
          b <- RedisCommands.get[RedisIO]("cancel-b").run(c).attempt
          _ <- (RedisCommands.del[RedisIO]("cancel-a") >> RedisCommands.del[RedisIO]("cancel-b")).run(admin)
        } yield b
      }
    }

  test("pool: a request after a cancelled one gets its own reply"){
    getAfterCancel(RedisConnection.pool[IO].withHost(_).withPort(_).build)
      .map(b => assertEquals(b.toOption, Some(Some("B"))))
  }

  test("direct: a request after a cancelled one does not get the cancelled request's reply"){
    getAfterCancel(RedisConnection.direct[IO].withHost(_).withPort(_).build)
      .map(b => assert(b.isLeft, s"Expected the connection to be unusable after a cancelled request, got $b"))
  }
}
