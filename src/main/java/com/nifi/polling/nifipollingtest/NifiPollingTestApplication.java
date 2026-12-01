package com.nifi.polling.nifipollingtest;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class NifiPollingTestApplication {

    public static void main(String[] args) {
        SpringApplication.run(NifiPollingTestApplication.class, args);
    }

}
