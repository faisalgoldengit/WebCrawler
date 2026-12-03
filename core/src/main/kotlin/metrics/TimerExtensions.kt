package org.example.metrics

import io.micrometer.core.instrument.Timer
import java.util.concurrent.TimeUnit

inline fun <T> Timer.timeBlock(block: () -> T): T{
    val start = System.nanoTime()
    try{
        return block()
    }
    finally{
        record(System.nanoTime() - start, TimeUnit.NANOSECONDS)
    }
}
