package com.tty.api.controllor;

import java.util.HashMap;
import java.util.Map;

/**
 * STOMP Frame representation
 */
public class StompFrame {
    private String command;
    private Map<String, String> headers;
    private String body;

    public StompFrame(String command) {
        this.command = command;
        this.headers = new HashMap<>();
        this.body = "";
    }

    public StompFrame(String command, Map<String, String> headers, String body) {
        this.command = command;
        this.headers = headers != null ? headers : new HashMap<>();
        this.body = body != null ? body : "";
    }

    public String getCommand() {
        return command;
    }

    public void setCommand(String command) {
        this.command = command;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    public void setHeaders(Map<String, String> headers) {
        this.headers = headers;
    }

    public String getBody() {
        return body;
    }

    public void setBody(String body) {
        this.body = body;
    }

    public void addHeader(String key, String value) {
        this.headers.put(key, value);
    }

    public String getHeader(String key) {
        return this.headers.get(key);
    }

    /**
     * Convert frame to STOMP protocol format
     */
    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        
        // Command
        sb.append(command).append("\n");
        
        // Headers
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            sb.append(entry.getKey()).append(":").append(entry.getValue()).append("\n");
        }
        
        // Empty line separates headers from body
        sb.append("\n");
        
        // Body
        if (body != null && !body.isEmpty()) {
            sb.append(body);
        }
        
        // NULL terminator
        sb.append("\u0000");
        
        return sb.toString();
    }
}
