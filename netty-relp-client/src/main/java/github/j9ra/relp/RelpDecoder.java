package github.j9ra.relp;

import java.nio.charset.StandardCharsets;
import java.util.List;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

// --- DECODER ---
// Reads bytes from the wire and groups them into full RELP frames.
public class RelpDecoder extends ByteToMessageDecoder {
	
	private static final byte SPACE = ' ';
    private static final byte LF = '\n';
	
    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        
    	// We need to mark where we start reading so we don't consume bytes 
        // if the frame is incomplete.
        int readerIndex = in.readerIndex();
        int writerIndex = in.writerIndex();

        // 1. Find the end of the TXNR (Transaction Number)
        int txnrEnd = in.indexOf(readerIndex, writerIndex, SPACE);
        if (txnrEnd == -1) return; // Wait for more data
    	
        // 2. Find the end of the COMMAND
        int cmdEnd = in.indexOf(txnrEnd + 1, writerIndex, SPACE);
        if (cmdEnd == -1) return; // Wait for more data 
        
        // 3. Find the end of DATALEN
        // According to the RELP spec, if datalen > 0, it ends with a SPACE.
        // If datalen == 0, there is no space, and it ends immediately with a LF (\n).
        int datalenEndSpace = in.indexOf(cmdEnd + 1, writerIndex, SPACE);
        int datalenEndLf = in.indexOf(cmdEnd + 1, writerIndex, LF);
        
        // Determine which delimiter comes first to figure out if we have data
        int datalenEnd = -1;
        boolean hasData = false;

        if (datalenEndSpace != -1 && (datalenEndLf == -1 || datalenEndSpace < datalenEndLf)) {
            datalenEnd = datalenEndSpace;
            hasData = true; 
        } else if (datalenEndLf != -1) {
            datalenEnd = datalenEndLf;
            hasData = false;
        } else {
            return; // Neither delimiter found yet, wait for more data
        }

        // 4. Parse the datalen integer
        CharSequence datalenStr = in.getCharSequence(cmdEnd + 1, datalenEnd - cmdEnd - 1, StandardCharsets.US_ASCII);
        int dataLen = 0;
        try {
            dataLen = Integer.parseInt(datalenStr.toString());
        } catch (NumberFormatException e) {
            // Malformed frame - close the connection
            ctx.close();
            return;
        }
        
        // --- WE HAVE A COMPLETE FRAME ---

        // Extract TXNR and Command
        String txnrStr = in.toString(readerIndex, txnrEnd - readerIndex, StandardCharsets.US_ASCII);
        long txnr = Long.parseLong(txnrStr);
        String command = in.toString(txnrEnd + 1, cmdEnd - txnrEnd - 1, StandardCharsets.US_ASCII);

        String data = "";
        if (hasData) {
            // Read the exact payload based on dataLen
            data = in.toString(datalenEnd + 1, dataLen, StandardCharsets.UTF_8);
            // Move the Netty buffer read pointer past the frame and the trailing LF
            in.readerIndex(datalenEnd + 1 + dataLen + 1);
        } else {
            // No data, just move the pointer past the LF
            in.readerIndex(datalenEnd + 1);
        }

        // 6. Pass the parsed message to the next handler in the pipeline (RelpClientHandler)
        out.add(new RelpMessage(txnr, command, data));
        
        
    }
}