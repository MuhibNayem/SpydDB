package dev.spyddb;

/** One column of a SpydQL result. */
public record SpydColumn(String name, SpydType type) {}
