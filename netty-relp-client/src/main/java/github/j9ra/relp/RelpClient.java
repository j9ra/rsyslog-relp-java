package github.j9ra.relp;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RelpClient {
    private static final Logger logger = LoggerFactory.getLogger(RelpClient.class);
    
    private final String host;
    private final int port;
    private EventLoopGroup workerGroup;

    public RelpClient(String host, int port) {
        this.host = host;
        this.port = port;
    }
    
    // Changed to return the active Channel
    public Channel connect() throws InterruptedException {
        workerGroup = new NioEventLoopGroup();

        Bootstrap b = new Bootstrap();
        b.group(workerGroup)
         .channel(NioSocketChannel.class)
         // Enable TCP keep-alive to keep the connection to rsyslog open
         .option(ChannelOption.SO_KEEPALIVE, true)
         // Inject our custom pipeline configuration
         .handler(new RelpChannelInitializer());
        
        logger.info("Connecting to RELP server at {}:{}", host, port);

        // Connect asynchronously, but block until the connection is established
        ChannelFuture f = b.connect(host, port).sync();
        
        return f.channel();
    }

    public void shutdown() {
    	// Shut down thread pools and release all resources gracefully
        logger.info("Shutting down Netty client...");
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
    }

    public static void main(String[] args) throws InterruptedException {
       
    	// Default rsyslog RELP port is often 20514 or 2514
    	RelpClient client = new RelpClient("127.0.0.1", 20514);
        
    	logger.info("Connecting to server...");
        Channel channel = client.connect();

        // Retrieve our specific handler from the Netty pipeline
        RelpClientHandler handler = channel.pipeline().get(RelpClientHandler.class);

        logger.info("Waiting for RELP handshake...");
        try {
            // Block the main thread until the Netty thread completes the future
            handler.getHandshakeFuture().join();
            logger.info("Handshake successful! Safe to send logs.");
        } catch (Exception e) {
        	logger.error("Handshake failed: " + e.getMessage());
            channel.close().sync();
            client.shutdown();
            return;
        }

        // Call your method!
        logger.info("Sending logs...");
        handler.sendLog("<134>Jan 1 00:00:00 localhost myapp: First message from main thread");
        handler.sendLog("<134>Jan 1 00:00:01 localhost myapp: Second message from main thread");
        
        // Wait for a few seconds to let the server acknowledge the messages
        //Thread.sleep(3000);
        
        // 1. Tell the handler to start the graceful protocol shutdown
        logger.info("Closing session...");
        handler.closeSession();
        
        // 2. Wait for the TCP channel to be fully closed by the handler
        channel.closeFuture().sync();
        
        // 3. Shut down Netty's thread pools
        client.shutdown();
        logger.info("Client shut down cleanly.");
    }
}