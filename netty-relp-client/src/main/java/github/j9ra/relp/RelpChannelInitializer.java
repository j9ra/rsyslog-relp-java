package github.j9ra.relp;

import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.logging.LogLevel;
import io.netty.handler.logging.LoggingHandler;

public class RelpChannelInitializer extends ChannelInitializer<SocketChannel> {

    @Override
    protected void initChannel(SocketChannel ch) {
        ChannelPipeline pipeline = ch.pipeline();

        // 1. Logging Handler (Optional but highly recommended)
        // Prints raw hex dumps of incoming/outgoing traffic to SLF4J. 
        // Invaluable for debugging protocol framing issues.
        pipeline.addLast("logger", new LoggingHandler(LogLevel.DEBUG));

        // 2. Outbound: Translates your Java objects into RELP byte frames
        pipeline.addLast("encoder", new RelpEncoder());

        // 3. Inbound: Translates raw bytes from rsyslog into Java objects
        pipeline.addLast("decoder", new RelpDecoder());

        // 4. Inbound: Contains your business logic (e.g., matching acks to sent messages)
        pipeline.addLast("handler", new RelpClientHandler());
    }
}