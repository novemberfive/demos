package com.tty.api.controllor;

import io.netty.channel.Channel;

import java.util.List;

/**
 * STOMP Message Broker - routes messages to subscribers
 */
public class StompMessageBroker {
    
    private static final StompMessageBroker INSTANCE = new StompMessageBroker();
    
    private StompMessageBroker() {
    }
    
    public static StompMessageBroker getInstance() {
        return INSTANCE;
    }
    
    /**
     * Broadcast message to all subscribers of a destination
     */
    public void broadcast(String destination, StompFrame messageFrame) {
        List<Channel> subscribers = StompSubscriptionManager.getInstance().getSubscribers(destination);
        
        System.out.println("Broadcasting to " + subscribers.size() + " subscribers on destination: " + destination);
        
        for (Channel channel : subscribers) {
            if (channel.isActive()) {
                // Get subscription ID for this channel
                String subscriptionId = StompSubscriptionManager.getInstance()
                        .getSubscriptionId(channel, destination);
                
                if (subscriptionId != null) {
                    // Update subscription header
                    messageFrame.addHeader("subscription", subscriptionId);
                }
                
                // Send message to subscriber
                StompFrameHandler.sendStompFrame(channel.pipeline().lastContext(), messageFrame);
            }
        }
    }
    
    /**
     * Send message to a specific channel
     */
    public void sendToChannel(Channel channel, StompFrame messageFrame) {
        if (channel.isActive()) {
            StompFrameHandler.sendStompFrame(channel.pipeline().lastContext(), messageFrame);
        }
    }
}
