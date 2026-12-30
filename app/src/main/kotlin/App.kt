import java.io.BufferedInputStream
import java.io.DataInputStream
import java.io.EOFException
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.ConcurrentHashMap


sealed interface RedisStoreValue {
    data class StringValue(val value: String) : RedisStoreValue
    data class ListValue(val values: List<String>) : RedisStoreValue
}

fun main(args: Array<String>) {
    System.err.println("Logs from your program will appear here!")

    val serverSocket = ServerSocket(6379)
    serverSocket.reuseAddress = true

    class Resp(val value: String? = null, val elements: List<Resp> = emptyList()) {
        fun asString(): String = value ?: ""
    }

    fun appendString(str: String?): ByteArray = "+$str\r\n".toByteArray(Charsets.UTF_8)

    fun appendBulkString(str: String): ByteArray {
        val bytes = str.toByteArray(Charsets.UTF_8)
        return "$${bytes.size}\r\n".toByteArray(Charsets.UTF_8) + bytes + "\r\n".toByteArray(Charsets.UTF_8)
    }

    fun appendInteger(num: Int): ByteArray = ":$num\r\n".toByteArray(Charsets.UTF_8)

    fun appendError(msg: String): ByteArray = "-ERR $msg\r\n".toByteArray(Charsets.UTF_8)

    fun appendArray(items: List<String>): ByteArray {
        var output = "*${items.size}\r\n".toByteArray(Charsets.UTF_8)
        for (item in items) {
            output += appendBulkString(item)
        }
        return output
    }

    fun DataInputStream.readRespLine(): String? {
        val builtStringFromDataStream = StringBuilder()
        while (true) {
            val builder = read()
            if (builder == -1) return if (builtStringFromDataStream.isEmpty()) null else throw EOFException()
            if (builder == '\r'.code) {
                read() // Consume '\n'
                return builtStringFromDataStream.toString()
            }
            builtStringFromDataStream.append(builder.toChar())
        }
    }

    fun readResp(input: DataInputStream): Resp? {
        val line = input.readRespLine() ?: return null

        return when (line.firstOrNull()) {
            '*' -> {
                val count = line.drop(1).toInt()
                Resp(elements = List(count) { readResp(input) ?: throw EOFException() })
            }

            '$' -> {
                val length = line.drop(1).toInt()
                if (length == -1) return Resp(value = null)
                val bytes = ByteArray(length)
                input.readFully(bytes)
                input.readRespLine() // Consume trailing \r\n
                Resp(value = String(bytes, Charsets.UTF_8))
            }

            '+' -> Resp(value = line.drop(1))
            // Fallback if a client sends plain text like "PING\r\n" instead of "*1\r\n$4\r\nPING\r\n"
            else -> Resp(elements = line.split(" ").map { Resp(value = it) })
        }
    }

    data class Entry(
        val value: RedisStoreValue,
        val expiresAt: Long? = null,
    )
    // Allows all threads to share the same key-value store
    val store = ConcurrentHashMap<String, Entry>()
    fun appendNullBulkString(): ByteArray = "$-1\r\n".toByteArray(Charsets.UTF_8)
    fun dispatchCommand(resp: Resp): ByteArray {
        val values = resp.elements.map { it.asString() }
        if (values.isEmpty()) throw IllegalArgumentException("Empty command")

        val command = values[0].uppercase()
        val args = values.drop(1)

        return when (command) {
            "PING" -> appendString("PONG")
            "ECHO" -> appendBulkString(args.getOrElse(0) { "" })
            "GET" -> {
                val key = args.getOrNull(0) ?: throw IllegalArgumentException("GET requires a key")
                val entry = store[key]

                if (entry == null) {
                    appendNullBulkString()
                } else if (entry.expiresAt != null && System.currentTimeMillis() >= entry.expiresAt) {
                    // Key has expired: remove it lazily (pass `entry` so we don't accidentally
                    // delete a newer value just written by another thread)
                    store.remove(key, entry)
                    appendNullBulkString()
                } else {
                    val storedValue = entry.value
                    if (storedValue is RedisStoreValue.StringValue) {
                        appendBulkString(storedValue.value)
                    } else {
                        appendNullBulkString()
                    }
                }
            }

            "SET" -> {
                val key = args.getOrNull(0) ?: throw IllegalArgumentException("SET requires a key")
                val value = args.getOrNull(1) ?: throw IllegalArgumentException("SET requires a value")
                var argumentIndex = 2
                var expirationTime: Long? = null

                while (argumentIndex < args.size) {
                    val arg = args[argumentIndex].uppercase()

                    if (arg == "EX") {
                        val expirationTimeInSeconds = args.getOrNull(argumentIndex + 1)?.toLongOrNull()
                            ?: throw IllegalArgumentException("EX requires a valid integer")
                        expirationTime = System.currentTimeMillis() + (expirationTimeInSeconds * 1000)
                        argumentIndex += 2
                    } else if (arg == "PX") {
                        val expirationTimeInMilliSeconds = args.getOrNull(argumentIndex + 1)?.toLongOrNull()
                            ?: throw IllegalArgumentException("PX requires a valid integer")
                        expirationTime = System.currentTimeMillis() + expirationTimeInMilliSeconds
                        argumentIndex += 2
                    } else {
                        throw IllegalArgumentException("Invalid argument or syntax error")
                    }
                }

                store[key] = Entry(RedisStoreValue.StringValue(value), expirationTime)
                appendString("OK")
            }

            "RPUSH" -> {
                val key = args.getOrNull(0) ?: throw IllegalArgumentException("RPUSH requires a key to create a list")
                val values = args.drop(1)
                val updatedList: List<String>
                val currentStoreValue = store[key]?.value

                if (values.isEmpty()) throw IllegalArgumentException("RPUSH requires a value to push to the list")

                if (currentStoreValue is RedisStoreValue.ListValue) {
                    updatedList = currentStoreValue.values + values
                } else {
                    updatedList = values
                }

                store[key] = Entry(RedisStoreValue.ListValue(updatedList))
                appendInteger(updatedList.size)
            }

            "LRANGE" -> {
                val key = args.getOrNull(0) ?: throw IllegalArgumentException("LRANGE requires a key to get a list")
                val firstRangeIndex =
                    args.getOrNull(1) ?: throw IllegalArgumentException("LRANGE requires a start index")
                val lastRangeIndex = args.getOrNull(2) ?: throw IllegalArgumentException("LRANGE requires an end index")
                val currentStoreValue = store[key]?.value
                var startIndex = firstRangeIndex.toInt()
                var endIndex = lastRangeIndex.toInt()
                val result = mutableListOf<String>()

                if (currentStoreValue is RedisStoreValue.ListValue) {
                    val listofValues = currentStoreValue.values
                    if (endIndex >= listofValues.size) {
                        endIndex = listofValues.size - 1
                    }
                    if (startIndex <= endIndex && startIndex < listofValues.size) {
                        for (i in startIndex..endIndex) {
                            result.add(listofValues[i])
                        }
                    }
                }

                appendArray(result)
            }

            else -> throw IllegalArgumentException("unknown command $command")
        }
    }

    fun handleRequest(socket: Socket) {
        socket.use { s ->
            val input = DataInputStream(BufferedInputStream(s.getInputStream()))
            val out = s.getOutputStream()

            while (true) {
                val resp = readResp(input) ?: break // Stop when client disconnects
                val responseBytes = try {
                    dispatchCommand(resp)
                } catch (e: Exception) {
                    appendError(e.message ?: "unknown error")
                }
                out.write(responseBytes)
                out.flush()
            }
        }
    }

    while (true) {
        val socket = serverSocket.accept()
        Thread { handleRequest(socket) }.start()
    }
}
