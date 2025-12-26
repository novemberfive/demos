package com.tty.api.controllor;

import io.netty.channel.Channel;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.List;
import java.util.ArrayList;

/**
 * Manages STOMP subscriptions
 */
public class StompSubscriptionManager {
    
    private static final StompSubscriptionManager INSTANCE = new StompSubscriptionManager();
    
    // Map: Channel -> List of Subscriptions
    private final Map<Channel, List<Subscription>> channelSubscriptions = new ConcurrentHashMap<>();
    
    // Map: Destination -> List of Channels
    private final Map<String, List<Channel>> destinationSubscribers = new ConcurrentHashMap<>();
    
    private StompSubscriptionManager() {
    }
    
    public static StompSubscriptionManager getInstance() {
        return INSTANCE;
    }
    
    /**
     * Add a subscription
     */
    public void addSubscription(Channel channel, String destination, String subscriptionId) {
        Subscription subscription = new Subscription(destination, subscriptionId);
        
        // Add to channel subscriptions
        channelSubscriptions.computeIfAbsent(channel, k -> new ArrayList<>()).add(subscription);
        
        // Add to destination subscribers
        destinationSubscribers.computeIfAbsent(destination, k -> new ArrayList<>()).add(channel);
        
        System.out.println("Added subscription: " + destination + " for channel: " + channel.id().asShortText());
    }
    
    /**
     * Remove a subscription by ID
     */
    public void removeSubscription(Channel channel, String subscriptionId) {
        List<Subscription> subscriptions = channelSubscriptions.get(channel);
        if (subscriptions != null) {
            Subscription toRemove = null;
            for (Subscription sub : subscriptions) {
                if (sub.getId().equals(subscriptionId)) {
                    toRemove = sub;
                    break;
                }
            }
            
            if (toRemove != null) {
                subscriptions.remove(toRemove);
                
                // Remove from destination subscribers
                List<Channel> channels = destinationSubscribers.get(toRemove.getDestination());
                if (channels != null) {
                    channels.remove(channel);
                    if (channels.isEmpty()) {
                        destinationSubscribers.remove(toRemove.getDestination());
                    }
                }
                
                System.out.println("Removed subscription: " + subscriptionId);
            }
        }
    }
    
    /**
     * Remove all subscriptions for a channel
     */
    public void removeAllSubscriptions(Channel channel) {
        List<Subscription> subscriptions = channelSubscriptions.remove(channel);
        if (subscriptions != null) {
            for (Subscription sub : subscriptions) {
                List<Channel> channels = destinationSubscribers.get(sub.getDestination());
                if (channels != null) {
                    channels.remove(channel);
                    if (channels.isEmpty()) {
                        destinationSubscribers.remove(sub.getDestination());
                    }
                }
            }
            System.out.println("Removed all subscriptions for channel: " + channel.id().asShortText());
        }
    }
    
    /**
     * Get all channels subscribed to a destination
     */
    public List<Channel> getSubscribers(String destination) {
        List<Channel> channels = destinationSubscribers.get(destination);
        return channels != null ? new ArrayList<>(channels) : new ArrayList<>();
    }
    
    /**
     * Get subscription ID for a channel and destination
     */
    public String getSubscriptionId(Channel channel, String destination) {
        List<Subscription> subscriptions = channelSubscriptions.get(channel);
        if (subscriptions != null) {
            for (Subscription sub : subscriptions) {
                if (sub.getDestination().equals(destination)) {
                    return sub.getId();
                }
            }
        }
        return null;
    }
    
    /**
     * Subscription inner class
     */
    private static class Subscription {
        private final String destination;
        private final String id;
        
        public Subscription(String destination, String id) {
            this.destination = destination;
            this.id = id;
        }
        
        public String getDestination() {
            return destination;
        }
        
        public String getId() {
            return id;
        }
    }
}
