package com.payguard.fraud;

import java.util.TimeZone;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class FraudServiceApplication {

    // Force UTC before JDBC driver loads so PostgreSQL never receives a
    // deprecated timezone alias (e.g. "Asia/Calcutta") during the startup
    // handshake (JDBC sends the JVM default timezone as a startup parameter).
    static {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    }

    public static void main(String[] args) {
        SpringApplication.run(FraudServiceApplication.class, args);
    }
}
