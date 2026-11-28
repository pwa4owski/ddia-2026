package ru.ddia.kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import ru.ddia.kafka.verify.VerifyCommand;

@SpringBootApplication
public class Hw3Application {
    public static void main(String[] args) {
        if (args.length == 1 && args[0].equals("verify")) {
            System.exit(VerifyCommand.run(System.getenv(), System.out, System.err));
        }
        SpringApplication.run(Hw3Application.class, args);
    }
}
