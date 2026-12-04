package com.simplematch.persistence;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Boots the rebuildable projection service. */
@SpringBootApplication
public class PersistenceApplication {
  /** Keeps the configuration class subclassable without exposing a public constructor. */
  PersistenceApplication() {}

  /** Starts the persistence service. */
  public static void main(String[] args) {
    SpringApplication.run(PersistenceApplication.class, args);
  }
}
