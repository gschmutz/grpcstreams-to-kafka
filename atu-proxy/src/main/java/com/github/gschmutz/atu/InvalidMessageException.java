package com.github.gschmutz.atu;

/** A source record that can never be forwarded (not JSON, missing or mistyped field). It goes to the dead-letter topic. */
public class InvalidMessageException extends Exception {

    public InvalidMessageException(String message) {
        super(message);
    }
}
