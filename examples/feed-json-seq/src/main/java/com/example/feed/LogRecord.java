package com.example.feed;

/**
 * One record of a {@link JsonSeqLog}: its JSON text, and where it is.
 *
 * @param partition the partition, the directory it is in
 * @param at        where it starts, at its record separator
 * @param after     just after it: a read from here starts with the next record
 * @param json      the JSON text, without the record separator and line feed around it
 */
public record LogRecord(String partition, Position at, Position after, String json) {
}
