package com.tty.api.controllor;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.PongWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * STOMP Frame Handler - handles STOMP protocol over WebSocket
 */
public class StompFrameHandler extends SimpleChannelInboundHandler<WebSocketFrame> {

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, WebSocketFrame frame) throws Exception {
        System.out.println("[DEBUG] Received WebSocket frame type: " + frame.getClass().getSimpleName());
        
        if (frame instanceof TextWebSocketFrame) {
            String content = ((TextWebSocketFrame) frame).text();
            System.out.println("[DEBUG] Frame content: " + content.substring(0, Math.min(100, content.length())) + "...");
            
            StompFrame stompFrame = parseStompFrame(content);
            
            if (stompFrame != null) {
                System.out.println("[DEBUG] Parsed STOMP command: " + stompFrame.getCommand());
                handleStompCommand(ctx, stompFrame);
            } else {
                System.out.println("[WARN] Failed to parse STOMP frame");
            }
        } else if (frame instanceof PingWebSocketFrame) {
            // Respond to ping with pong
            ctx.writeAndFlush(new PongWebSocketFrame(frame.content().retain()));
            System.out.println("[DEBUG] Responded to PING with PONG");
        } else if (frame instanceof PongWebSocketFrame) {
            // Pong received, just log it
            System.out.println("[DEBUG] PONG received");
        } else if (frame instanceof CloseWebSocketFrame) {
            System.out.println("[DEBUG] Close frame received");
            ctx.close();
        } else {
            System.out.println("[WARN] Received non-text WebSocket frame, ignoring: " + frame.getClass().getName());
        }
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        System.out.println("Client connected: " + ctx.channel().id().asShortText());
        System.out.println("Channel active, waiting for STOMP frames...");
        super.channelActive(ctx);
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        System.out.println("[DEBUG] User event triggered: " + evt.getClass().getName());
        super.userEventTriggered(ctx, evt);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        System.out.println("Client disconnected: " + ctx.channel().id().asShortText());
        // Clean up subscriptions
        StompSubscriptionManager.getInstance().removeAllSubscriptions(ctx.channel());
        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        System.err.println("====== EXCEPTION CAUGHT ======");
        System.err.println("Channel: " + ctx.channel().id().asShortText());
        System.err.println("Error Type: " + cause.getClass().getName());
        System.err.println("Error Message: " + cause.getMessage());
        cause.printStackTrace();
        System.err.println("==============================");
        ctx.close();
    }

    /**
     * Parse STOMP frame from text
     */
    private StompFrame parseStompFrame(String content) {
        if (content == null || content.trim().isEmpty()) {
            return null;
        }

        String[] lines = content.split("\n");
        if (lines.length == 0) {
            return null;
        }

        String command = lines[0].trim();
        Map<String, String> headers = new HashMap<>();
        StringBuilder body = new StringBuilder();
        
        boolean headerSection = true;
        for (int i = 1; i < lines.length; i++) {
            String line = lines[i];
            
            if (headerSection) {
                if (line.trim().isEmpty()) {
                    headerSection = false;
                    continue;
                }
                
                int colonIndex = line.indexOf(':');
                if (colonIndex > 0) {
                    String key = line.substring(0, colonIndex).trim();
                    String value = line.substring(colonIndex + 1).trim();
                    headers.put(key, value);
                }
            } else {
                // Body section
                if (line.equals("\u0000") || line.equals("^@")) {
                    break;
                }
                if (body.length() > 0) {
                    body.append("\n");
                }
                body.append(line);
            }
        }

        return new StompFrame(command, headers, body.toString());
    }

    /**
     * Handle STOMP commands
     */
    private void handleStompCommand(ChannelHandlerContext ctx, StompFrame frame) {
        String command = frame.getCommand();
        
        switch (command.toUpperCase()) {
            case "CONNECT":
            case "STOMP":
                handleConnect(ctx, frame);
                break;
            case "SUBSCRIBE":
                handleSubscribe(ctx, frame);
                break;
            case "UNSUBSCRIBE":
                handleUnsubscribe(ctx, frame);
                break;
            case "SEND":
                handleSend(ctx, frame);
                break;
            case "DISCONNECT":
                handleDisconnect(ctx, frame);
                break;
            default:
                System.out.println("Unknown STOMP command: " + command);
        }
    }

    /**
     * Handle CONNECT command
     */
    private void handleConnect(ChannelHandlerContext ctx, StompFrame frame) {
        System.out.println("CONNECT received from: " + ctx.channel().id().asShortText());
        
        // Send CONNECTED frame
        StompFrame connectedFrame = new StompFrame("CONNECTED");
        connectedFrame.addHeader("version", "1.2");
        connectedFrame.addHeader("heart-beat", "0,0");
        connectedFrame.addHeader("session", ctx.channel().id().asShortText());
        
        sendStompFrame(ctx, connectedFrame);
    }

    /**
     * Handle SUBSCRIBE command
     */
    private void handleSubscribe(ChannelHandlerContext ctx, StompFrame frame) {
        String destination = frame.getHeader("destination");
        String id = frame.getHeader("id");
        
        if (destination != null && id != null) {
            System.out.println("SUBSCRIBE: " + destination + " (id: " + id + ")");
            StompSubscriptionManager.getInstance().addSubscription(ctx.channel(), destination, id);
            
            // Send receipt if requested
            String receiptId = frame.getHeader("receipt");
            if (receiptId != null) {
                StompFrame receiptFrame = new StompFrame("RECEIPT");
                receiptFrame.addHeader("receipt-id", receiptId);
                sendStompFrame(ctx, receiptFrame);
            }
        }
    }

    /**
     * Handle UNSUBSCRIBE command
     */
    private void handleUnsubscribe(ChannelHandlerContext ctx, StompFrame frame) {
        String id = frame.getHeader("id");
        
        if (id != null) {
            System.out.println("UNSUBSCRIBE: id=" + id);
            StompSubscriptionManager.getInstance().removeSubscription(ctx.channel(), id);
            
            // Send receipt if requested
            String receiptId = frame.getHeader("receipt");
            if (receiptId != null) {
                StompFrame receiptFrame = new StompFrame("RECEIPT");
                receiptFrame.addHeader("receipt-id", receiptId);
                sendStompFrame(ctx, receiptFrame);
            }
        }
    }

    /**
     * Handle SEND command
     */
    private void handleSend(ChannelHandlerContext ctx, StompFrame frame) {
        String destination = frame.getHeader("destination");
        String body = frame.getBody();
        
        if (destination != null) {
            System.out.println("SEND to: " + destination + ", body: " + body);
            
            // Create MESSAGE frame
            StompFrame messageFrame = new StompFrame("MESSAGE");
            messageFrame.addHeader("destination", destination);
            messageFrame.addHeader("message-id", String.valueOf(System.currentTimeMillis()));
            messageFrame.addHeader("subscription", "0");
            messageFrame.setBody(body);
            
            // Broadcast to all subscribers
            StompMessageBroker.getInstance().broadcast(destination, messageFrame);
            
            // Send receipt if requested
            String receiptId = frame.getHeader("receipt");
            if (receiptId != null) {
                StompFrame receiptFrame = new StompFrame("RECEIPT");
                receiptFrame.addHeader("receipt-id", receiptId);
                sendStompFrame(ctx, receiptFrame);
            }
        }
    }

    /**
     * Handle DISCONNECT command
     */
    private void handleDisconnect(ChannelHandlerContext ctx, StompFrame frame) {
        System.out.println("DISCONNECT received from: " + ctx.channel().id().asShortText());
        
        // Send receipt if requested
        String receiptId = frame.getHeader("receipt");
        if (receiptId != null) {
            StompFrame receiptFrame = new StompFrame("RECEIPT");
            receiptFrame.addHeader("receipt-id", receiptId);
            sendStompFrame(ctx, receiptFrame);
        }
        
        ctx.close();
    }

    /**
     * Send STOMP frame to client
     */
    public static void sendStompFrame(ChannelHandlerContext ctx, StompFrame frame) {
        String frameStr = frame.toString();
        ctx.writeAndFlush(new TextWebSocketFrame(frameStr));
    }
}
