package dev.sonicdb;

/** One column of a SonicQL result. */
public record SonicColumn(String name, SonicType type) {}
