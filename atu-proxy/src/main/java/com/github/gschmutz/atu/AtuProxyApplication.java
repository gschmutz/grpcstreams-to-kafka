package com.github.gschmutz.atu;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
@ConfigurationPropertiesScan
public class AtuProxyApplication {

    public static void main(String[] args) {
        SpringApplication.run(AtuProxyApplication.class, args);
    }

    @Bean(destroyMethod = "")
    AtuProxy atuProxy(AtuProxyProperties properties, MeterRegistry meters) {
        return new AtuProxy(properties, meters);
    }

    /** Starts reading once the application is up and drains on shutdown. */
    @Bean
    SmartLifecycle atuProxyLifecycle(AtuProxy proxy) {
        return new SmartLifecycle() {
            private boolean started;

            @Override
            public void start() {
                proxy.start();
                started = true;
            }

            @Override
            public void stop() {
                proxy.close();
                started = false;
            }

            @Override
            public boolean isRunning() {
                return started;
            }
        };
    }

    @Bean
    HealthIndicator atuProxyHealth(AtuProxy proxy) {
        return () -> {
            var builder = proxy.healthy() ? Health.up() : Health.down();
            builder.withDetail("inFlight", proxy.inFlight());
            if (proxy.failure() != null) {
                builder.withDetail("failure", proxy.failure().toString());
            }
            return builder.build();
        };
    }
}
