package com.tty.api.controllor;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;

/**
 * Debug handler to log all inbound messages
 */
public class DebugHandler extends ChannelInboundHandlerAdapter {
    
    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        System.out.println("[DEBUG-HANDLER] Received message type: " + msg.getClass().getName());
        if (msg instanceof CloseWebSocketFrame) {
            CloseWebSocketFrame closeFrame = (CloseWebSocketFrame) msg;
            System.out.println("[DEBUG-HANDLER] *** CLOSE FRAME DETECTED ***");
            System.out.println("[DEBUG-HANDLER] Close status code: " + closeFrame.statusCode());
            System.out.println("[DEBUG-HANDLER] Close reason: " + closeFrame.reasonText());
        } else {
            System.out.println("[DEBUG-HANDLER] Message content: " + msg);
        }
        super.channelRead(ctx, msg);
    }
    
    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        System.out.println("[DEBUG-HANDLER] User event: " + evt.getClass().getName());
        super.userEventTriggered(ctx, evt);
    }
    
    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        System.out.println("[DEBUG-HANDLER] *** Channel became INACTIVE ***");
        super.channelInactive(ctx);
    }
}
