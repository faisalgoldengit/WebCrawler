package org.example.metrics

import com.sun.net.httpserver.HttpServer
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import java.net.InetSocketAddress

fun startMetricsServer(registry: PrometheusMeterRegistry, port: Int): HttpServer{
    val server = HttpServer.create(InetSocketAddress(port), 0)
    server.createContext("/metrics"){exchange ->
        val body = registry.scrape().toByteArray()
        exchange.responseHeaders.add("Content-Type", "text/plain;version=0.0.4;charset=utf-8")
        exchange.sendResponseHeaders(200, body.size.toLong())
        exchange.responseBody.use{it.write(body)}

    }
    server.start()
    return server
}
