import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

public class ClienteChat {

    private static final Charset UTF8 = StandardCharsets.UTF_8;
    private static final int TAM_BUFFER = 2048;

    private final String host;
    private final int puerto;
    private String nickname;
    private SocketChannel canal;
    private Selector selector;
    private volatile boolean corriendo;

    public ClienteChat(String host, int puerto) {
        this.host = host;
        this.puerto = puerto;
        this.corriendo = true;
    }

    public void iniciar() {
        try (BufferedReader teclado = new BufferedReader(new InputStreamReader(System.in, UTF8))) {
            System.out.print("Ingresa tu nickname: ");
            nickname = teclado.readLine().trim();

            if (nickname.isEmpty()) {
                System.err.println("Nickname no puede estar vacio.");
                return;
            }

            conectar();

            Thread receptor = new Thread(new Receptor(), "receptor");
            receptor.setDaemon(true);
            receptor.start();

            try { Thread.sleep(50); } catch (InterruptedException ignored) { }

            enviarComando("L|" + nickname);

            System.out.println("\n=== CHAT DE SALAS ===");
            System.out.println("Comandos:");
            System.out.println("  texto normal    -> enviar mensaje a la sala actual");
            System.out.println("  /salas          -> listar salas disponibles");
            System.out.println("  /usuarios       -> listar usuarios en la sala");
            System.out.println("  /crear <nombre> -> crear nueva sala");
            System.out.println("  /unirse <sala>  -> unirse a una sala");
            System.out.println("  /salir          -> desconectarse\n");

            String linea;
            while (corriendo && (linea = teclado.readLine()) != null) {
                if (linea.isEmpty()) continue;

                if (linea.equals("/salir")) {
                    enviarComando("Q");
                    corriendo = false;
                    break;
                } else if (linea.equals("/salas")) {
                    enviarComando("LR");
                } else if (linea.equals("/usuarios")) {
                    enviarComando("LU");
                } else if (linea.startsWith("/crear ")) {
                    String nombreSala = linea.substring(7).trim();
                    if (!nombreSala.isEmpty()) {
                        enviarComando("CR|" + nombreSala);
                    }
                } else if (linea.startsWith("/unirse ")) {
                    String nombreSala = linea.substring(8).trim();
                    if (!nombreSala.isEmpty()) {
                        enviarComando("JR|" + nombreSala);
                    }
                } else {
                    enviarComando("M|" + linea);
                }
            }
        } catch (IOException e) {
            if (corriendo) {
                System.err.println("Error: " + e.getMessage());
            }
        } finally {
            corriendo = false;
            desconectar();
        }
    }

    private void conectar() throws IOException {
        canal = SocketChannel.open(new InetSocketAddress(host, puerto));
        canal.configureBlocking(false);

        selector = Selector.open();
        canal.register(selector, SelectionKey.OP_READ);

        System.out.println("Conectado al servidor " + host + ":" + puerto);
    }

    private void enviarComando(String comando) {
        if (canal == null || !canal.isOpen()) return;

        String mensaje = comando + "\n";
        byte[] bytes = mensaje.getBytes(UTF8);
        ByteBuffer buf = ByteBuffer.wrap(bytes);

        try {
            while (buf.hasRemaining()) {
                int escritos = canal.write(buf);
                if (escritos == 0) {
                    Thread.sleep(10);
                }
            }
        } catch (IOException | InterruptedException e) {
            if (corriendo) {
                System.err.println("Error al enviar: " + e.getMessage());
            }
            corriendo = false;
        }
    }

    private class Receptor implements Runnable {
        @Override
        public void run() {
            ByteBuffer buf = ByteBuffer.allocate(TAM_BUFFER);
            StringBuilder acumulador = new StringBuilder();

            try {
                while (corriendo) {
                    int listos = selector.select(100);
                    if (listos == 0) continue;

                    for (SelectionKey key : selector.selectedKeys()) {
                        if (!key.isValid()) continue;

                        if (key.isReadable()) {
                            SocketChannel ch = (SocketChannel) key.channel();
                            buf.clear();
                            int leidos = ch.read(buf);

                            if (leidos == -1) {
                                System.out.println("\n[Desconectado del servidor]");
                                corriendo = false;
                                return;
                            }

                            if (leidos > 0) {
                                buf.flip();
                                String datos = UTF8.decode(buf).toString();
                                acumulador.append(datos);
                                procesarLineas(acumulador);
                            }
                        }
                    }
                    selector.selectedKeys().clear();
                }
            } catch (IOException e) {
                if (corriendo) {
                    System.out.println("\n[Conexion perdida: " + e.getMessage() + "]");
                }
                corriendo = false;
            }
        }

        private void procesarLineas(StringBuilder acumulador) {
            while (true) {
                int idx = acumulador.indexOf("\n");
                if (idx == -1) break;

                String linea = acumulador.substring(0, idx).replace("\r", "");
                acumulador.delete(0, idx + 1);

                if (!linea.isEmpty()) {
                    mostrarMensaje(linea);
                }
            }
        }
    }

    private void mostrarMensaje(String linea) {
        String[] partes = linea.split("\\|", 4);

        switch (partes[0]) {
            case "M": {
                String sala = partes.length > 1 ? partes[1] : "?";
                String usuario = partes.length > 2 ? partes[2] : "?";
                String contenido = partes.length > 3 ? partes[3] : "";

                boolean esPropio = usuario.equals(nickname);
                String prefijo = esPropio
                    ? "\033[36m[" + sala + "] tu:\033[0m "
                    : "\033[33m[" + sala + "] " + usuario + ":\033[0m ";
                System.out.println(prefijo + contenido);
                break;
            }
            case "S": {
                String contenido = partes.length > 1 ? partes[1] : "";
                System.out.println("\033[32m[SISTEMA] " + contenido + "\033[0m");
                break;
            }
            case "E": {
                String contenido = partes.length > 1 ? partes[1] : "";
                System.out.println("\033[31m[ERROR] " + contenido + "\033[0m");
                break;
            }
            case "LR": {
                if (partes.length < 2) break;
                String[] listaSalas = partes[1].split(",");
                System.out.println("\n\033[1;36m=== SALAS DISPONIBLES ===\033[0m");
                for (String sala : listaSalas) {
                    boolean activa = sala.endsWith("(*)");
                    String nombre = activa ? sala.substring(0, sala.length() - 3) : sala;
                    if (activa) {
                        System.out.println("  \033[1;32m* " + nombre + " (actual)\033[0m");
                    } else {
                        System.out.println("  - " + nombre);
                    }
                }
                System.out.println();
                break;
            }
            case "LU": {
                if (partes.length < 2) break;
                String[] listaUsuarios = partes[1].split(",");
                System.out.println("\n\033[1;36m=== USUARIOS EN LA SALA ===\033[0m");
                for (String usuario : listaUsuarios) {
                    boolean esPropio = usuario.endsWith("(tu)");
                    String nombre = esPropio ? usuario.substring(0, usuario.length() - 4) : usuario;
                    if (esPropio) {
                        System.out.println("  \033[1;32m* " + nombre + " (tu)\033[0m");
                    } else {
                        System.out.println("  - " + nombre);
                    }
                }
                System.out.println();
                break;
            }
            default:
                System.out.println("\033[90m" + linea + "\033[0m");
                break;
        }
    }

    private void desconectar() {
        corriendo = false;
        try {
            if (selector != null) selector.close();
        } catch (IOException ignored) {
        }
        try {
            if (canal != null) canal.close();
        } catch (IOException ignored) {
        }
        System.out.println("Desconectado.");
    }

    public static void main(String[] args) {
        String host = "localhost";
        int puerto = 5000;

        if (args.length >= 1) host = args[0];
        if (args.length >= 2) {
            try {
                puerto = Integer.parseInt(args[1]);
            } catch (NumberFormatException e) {
                System.err.println("Puerto invalido. Usando " + puerto);
            }
        }

        ClienteChat cliente = new ClienteChat(host, puerto);
        cliente.iniciar();
    }
}
