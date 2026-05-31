package bgu.spl.net.impl.stomp;
import bgu.spl.net.srv.Server;

public class StompServer {

    public static void main(String[] args) {
        if (args.length < 2) {
            System.out.println("Error: Missing arguments. Usage: <port> <server_type>");
            return;
        }

        
        int port = Integer.parseInt(args[0]);
        String serverType = args[1];

        if (serverType.equals("tpc")) {
            Server.<String>threadPerClient(
                    port,
                    () -> new StompMessagingProtocolImpl(),
                    () -> new StompEncoderDecoder()).serve();

        } else if (serverType.equals("reactor")) {
            Server.<String>reactor(
                    Runtime.getRuntime().availableProcessors(),
                    port,
                    () -> new StompMessagingProtocolImpl(),
                    () -> new StompEncoderDecoder()).serve();

        } else {
            System.out.println("Error: Unknown server type. Use 'tpc' or 'reactor'.");
        }
    }
}
