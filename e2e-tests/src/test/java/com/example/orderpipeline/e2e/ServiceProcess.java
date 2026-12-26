package com.example.orderpipeline.e2e;

import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** One service running as a real JVM process, so a test can stop it the way a crash or an OOM-kill would. */
final class ServiceProcess {

    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(120);

    private final String name;
    private final Path jar;
    private final Path logFile;
    private final Map<String, String> environment;
    private final List<String> arguments;
    // Fixed for the life of the test run so a restarted service is reachable at the same address.
    private final int port = freePort();
    private final HttpClient http = HttpClient.newHttpClient();

    private Process process;

    ServiceProcess(String name, Path jar, Path logDir, Map<String, String> environment, List<String> arguments) {
        this.name = name;
        this.jar = jar;
        this.logFile = logDir.resolve(name + ".log");
        this.environment = environment;
        this.arguments = arguments;
    }

    String baseUrl() {
        return "http://localhost:" + port;
    }

    boolean isRunning() {
        return process != null && process.isAlive();
    }

    /** Starts the service and returns once it reports ready. */
    void start() {
        if (!Files.isRegularFile(jar)) {
            throw new IllegalStateException(jar + " does not exist; run 'mvn package' before the e2e tests");
        }
        var command = new ArrayList<>(List.of(javaExecutable(), "-Xmx256m", "-jar", jar.toString()));
        command.addAll(arguments);
        var builder = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(logFile.toFile()));
        builder.environment().putAll(environment);
        builder.environment().put("SERVER_PORT", Integer.toString(port));
        try {
            Files.createDirectories(logFile.getParent());
            process = builder.start();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot start " + name, e);
        }
        try {
            await().atMost(STARTUP_TIMEOUT).pollInterval(Duration.ofMillis(250)).until(this::isReady);
        } catch (RuntimeException e) {
            kill();
            throw new IllegalStateException(name + " did not become ready, see " + logFile, e);
        }
    }

    /** SIGKILL: no shutdown hooks, no consumer leave-group, no chance to finish the current transaction. */
    void kill() {
        if (process == null) {
            return;
        }
        process.destroyForcibly();
        waitForExit();
    }

    /** Graceful stop (SIGTERM), used for cleanup. */
    void stop() {
        if (process == null || !process.isAlive()) {
            return;
        }
        process.destroy();
        try {
            if (!process.waitFor(35, TimeUnit.SECONDS)) {
                kill();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            kill();
        }
    }

    private boolean isReady() {
        if (!process.isAlive()) {
            throw new IllegalStateException(name + " exited during startup");
        }
        var request = HttpRequest.newBuilder(URI.create(baseUrl() + "/actuator/health/readiness")).GET().build();
        try {
            return http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
        } catch (IOException e) {
            return false; // not listening yet
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while starting " + name, e);
        }
    }

    private void waitForExit() {
        try {
            process.waitFor();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String javaExecutable() {
        return Path.of(System.getProperty("java.home"), "bin", "java").toString();
    }

    private static int freePort() {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException("No free port available", e);
        }
    }
}
