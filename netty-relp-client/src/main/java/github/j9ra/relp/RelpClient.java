package github.j9ra.relp;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RelpClient {
    private static final Logger logger = LoggerFactory.getLogger(RelpClient.class);
    
    private final Bootstrap bootstrap;
    private final EventLoopGroup workerGroup;
    
    private final String host;
    private final int port;
    
    private int initAttempts = 0;
    

    private Channel channel;
    private RelpClientHandler handler;
    
    ChannelFuture connectFuture;
    
    
    private final CompletableFuture<Void> connectedFuture = new CompletableFuture<>();
    
    
    public RelpClient(String host, int port) {
    	this.bootstrap = new Bootstrap();
    	this.workerGroup = new NioEventLoopGroup();
        this.host = host;
        this.port = port;
        
        bootstrap.group(workerGroup)
        .channel(NioSocketChannel.class)
        // Enable TCP keep-alive to keep the connection to rsyslog open
        .option(ChannelOption.SO_KEEPALIVE, true)
        // Inject our custom pipeline configuration
        .handler(new RelpChannelInitializer());
    }
    
    
    private RelpClientHandler getRelpHandler(Channel channel) {
    	return channel.pipeline().get(RelpClientHandler.class);
    }
    
    // Changed to return the active Channel
    public void connect()  {
        
        logger.info("Connecting to RELP server at {}:{}", host, port);

        // Connect asynchronously, support initial reconnect
        this.connectFuture = bootstrap.connect(host, port).addListener((ChannelFuture future) -> {
            if (future.isSuccess()) {
                logger.info("Initial connection established!");
                initAttempts = 0; // Reset counter
                
                this.channel = future.channel();
                // Retrieve our specific handler from the Netty pipeline
                handler = channel.pipeline().get(RelpClientHandler.class);
                // done
                connectedFuture.complete(null);
            } else {
                initAttempts++;
                // Exponential backoff for initial failure (e.g., 2s, 4s, 8s...)
                long delay = Math.min((long) Math.pow(2, initAttempts), 60);
                logger.warn("Initial connection failed. Retrying in {}s...", delay);

                future.channel().eventLoop().schedule(this::connect, delay, TimeUnit.SECONDS);
            }
        });
        

    }
    
    public void sessionAwait() {
    	
    	logger.info("Wait for RELP server session to open...");
    	
    	connectedFuture.thenCompose(s -> getRelpHandler(connectFuture.channel()).getHandshakeFuture() ).join();
    	
    	logger.info("Session opened. Safe to send logs.");

    }
    
    public void sendLog(String message) {
    	this.handler.sendLog(message);
    }

    public void close() {
    	// 1. Tell the handler to start the graceful protocol shutdown
        logger.info("Closing session...");
        handler.closeSession();
        
        // 2. Wait for the TCP channel to be fully closed by the handler
        channel.closeFuture().syncUninterruptibly();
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
        client.connect();
      

        logger.info("Waiting for RELP handshake...");
        client.sessionAwait();

        // Call your method!
        logger.info("Sending logs...");
        client.sendLog("<134>Jan 1 00:00:00 localhost myapp: First message from main thread");
        client.sendLog("<134>Jan 1 00:00:01 localhost myapp: Second message from main thread");
        
        // Gracefull session close
        client.close();
        
        // 3. Shut down Netty's thread pools
        client.shutdown();
        logger.info("Client shut down cleanly.");
    }
}