package github.j9ra.relp;

import java.nio.charset.StandardCharsets;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

// --- ENCODER ---
// Converts a custom RelpMessage object into bytes to send over the wire.
public class RelpEncoder extends MessageToByteEncoder<RelpMessage> { // Replace Object with your RelpMessage class
	
	private static final byte SPACE = ' ';
    private static final byte LF = '\n';

    @Override
    protected void encode(ChannelHandlerContext ctx, RelpMessage msg, ByteBuf out) {
        // 1. Convert the payload to bytes first. 
        // We MUST use the byte length, not the String character length, for 'datalen'.
        byte[] dataBytes = msg.getData().getBytes(StandardCharsets.UTF_8);
        int dataLen = dataBytes.length;

        // 2. Format the header: "txnr command datalen"
        StringBuilder sb = new StringBuilder();
        sb.append(msg.getTxnr()).append(' ');
        sb.append(msg.getCommand()).append(' ');
        sb.append(dataLen);
        String header = sb.toString();
        
        // Write the header in US-ASCII (standard for RELP headers)
        out.writeCharSequence(header, StandardCharsets.US_ASCII);

        // 3. If there is data, append a space followed by the payload bytes
        if (dataLen > 0) {
            out.writeByte(SPACE);
            out.writeBytes(dataBytes);
        }

        // 4. Terminate the frame with a Line Feed (\n)
        out.writeByte(LF);
    }
}