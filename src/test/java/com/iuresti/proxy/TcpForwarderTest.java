package com.iuresti.proxy;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TcpForwarderTest {

    private ServerSocket echoServer;
    private Thread echoThread;

    @BeforeEach
    void startEchoServer() throws IOException {
        echoServer = new ServerSocket(0);
        echoThread = new Thread(() -> {
            while (!echoServer.isClosed()) {
                try {
                    Socket socket = echoServer.accept();
                    new Thread(() -> echo(socket)).start();
                } catch (IOException ignored) {
                    // server closed
                }
            }
        });
        echoThread.start();
    }

    @AfterEach
    void stopEchoServer() throws Exception {
        echoServer.close();
        echoThread.join(2000);
    }

    @Test
    void stopReleasesTheListenPort() throws Exception {
        int listenPort = freePort();
        TcpForwarder forwarder = new TcpForwarder(rule(listenPort));
        forwarder.start();
        assertEquals("hello", sendThrough(listenPort, "hello"));

        forwarder.stop();

        assertDoesNotThrow(() -> new ServerSocket(listenPort).close());
    }

    @Test
    void portCanBeForwardedAgainAfterStop() throws Exception {
        int listenPort = freePort();
        TcpForwarder first = new TcpForwarder(rule(listenPort));
        first.start();
        first.stop();

        TcpForwarder second = new TcpForwarder(rule(listenPort));
        second.start();
        try {
            assertEquals("again", sendThrough(listenPort, "again"));
        } finally {
            second.stop();
        }
    }

    @Test
    void startFailsWhenThePortIsAlreadyInUse() throws Exception {
        try (ServerSocket busy = new ServerSocket(0)) {
            TcpForwarder forwarder = new TcpForwarder(rule(busy.getLocalPort()));

            assertThrows(IOException.class, forwarder::start);
        }
    }

    private ForwardRule rule(int listenPort) {
        ForwardRule rule = new ForwardRule();
        rule.setListenPort(listenPort);
        rule.setForwardHost("127.0.0.1");
        rule.setForwardPort(echoServer.getLocalPort());
        return rule;
    }

    private static String sendThrough(int port, String message) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(2000);
            byte[] bytes = message.getBytes(StandardCharsets.UTF_8);
            socket.getOutputStream().write(bytes);
            byte[] reply = socket.getInputStream().readNBytes(bytes.length);
            return new String(reply, StandardCharsets.UTF_8);
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void echo(Socket socket) {
        try (socket; InputStream in = socket.getInputStream(); OutputStream out = socket.getOutputStream()) {
            in.transferTo(out);
        } catch (IOException ignored) {
            // connection closed
        }
    }
}
