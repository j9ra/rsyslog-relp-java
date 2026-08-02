package github.j9ra.relp;

public class RelpMessage {
    private final long txnr;
    private final String command;
    private final String data;

    public RelpMessage(long txnr, String command, String data) {
        this.txnr = txnr;
        this.command = command;
        this.data = data == null ? "" : data;
    }

    public long getTxnr() { return txnr; }
    public String getCommand() { return command; }
    public String getData() { return data; }

    @Override
    public String toString() {
        return String.format("RelpMessage[txnr=%d, command='%s', dataLength=%d]", 
                             txnr, command, data.length());
    }
}