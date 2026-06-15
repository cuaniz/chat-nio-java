import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SelectableChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;

public class ServidorChatNIO {

    private static final Charset UTF8 = StandardCharsets.UTF_8;
    private static final int PUERTO = 5000;
    private static final int TAM_BUFFER = 2048;
    private static final String SALA_GENERAL = "general";
    private static final int TIMEOUT_SELECTOR = 200;

    private final Selector selector;
    private final ServerSocketChannel canalServidor;
    private boolean corriendo;

    private final Map<String, Set<SocketChannel>> salas;
    private final Map<SocketChannel, InfoCliente> clientes;

    private static class InfoCliente {
        final String nickname;
        String salaActual;
        final StringBuilder bufferLectura;
        final ConcurrentLinkedQueue<ByteBuffer> colaEscritura;

        InfoCliente(String nickname) {
            this.nickname = nickname;
            this.salaActual = SALA_GENERAL;
            this.bufferLectura = new StringBuilder();
            this.colaEscritura = new ConcurrentLinkedQueue<>();
        }
    }

    public ServidorChatNIO() throws IOException {
        this.selector = Selector.open();
        this.canalServidor = ServerSocketChannel.open();
        this.canalServidor.configureBlocking(false);
        this.canalServidor.bind(new InetSocketAddress(PUERTO));
        this.canalServidor.register(selector, SelectionKey.OP_ACCEPT);
        this.salas = new HashMap<>();
        this.salas.put(SALA_GENERAL, new LinkedHashSet<>());
        this.clientes = new HashMap<>();
        this.corriendo = true;
    }

    public void iniciar() {
        System.out.println("=== SERVIDOR DE CHAT CON SALAS (NIO) ===");
        System.out.println("Puerto: " + PUERTO);
        System.out.println("Sala '" + SALA_GENERAL + "' creada.");
        System.out.println("Esperando clientes...\n");

        try {
            while (corriendo) {
                if (selector.select(TIMEOUT_SELECTOR) == 0) {
                    continue;
                }

                Iterator<SelectionKey> it = selector.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();

                    if (!key.isValid()) continue;

                    try {
                        if (key.isAcceptable()) {
                            aceptarConexion();
                        } else if (key.isReadable()) {
                            leerCliente(key);
                        } else if (key.isWritable()) {
                            escribirCliente(key);
                        }
                    } catch (IOException e) {
                        System.err.println("Error en canal: " + e.getMessage());
                        key.cancel();
                        desconectarCliente((SocketChannel) key.channel());
                    }
                }
            }
        } catch (IOException e) {
            e.printStackTrace();
        } finally {
            detener();
        }
    }

    private void aceptarConexion() throws IOException {
        SocketChannel canalCliente = canalServidor.accept();
        if (canalCliente == null) return;

        canalCliente.configureBlocking(false);
        canalCliente.register(selector, SelectionKey.OP_READ);
        System.out.println("Nueva conexion aceptada: " + canalCliente.getRemoteAddress());
    }

    private void leerCliente(SelectionKey key) throws IOException {
        SocketChannel canal = (SocketChannel) key.channel();
        ByteBuffer buf = ByteBuffer.allocate(TAM_BUFFER);
        int leidos;

        try {
            leidos = canal.read(buf);
        } catch (IOException e) {
            desconectarCliente(canal);
            return;
        }

        if (leidos == -1) {
            desconectarCliente(canal);
            return;
        }

        if (leidos == 0) return;

        buf.flip();
        String datos = UTF8.decode(buf).toString();
        InfoCliente info = clientes.get(canal);

        if (info == null) {
            procesarLogin(canal, datos);
        } else {
            info.bufferLectura.append(datos);
            procesarBuffer(canal, info);
        }
    }

    private void enviarErrorYDesconectar(SocketChannel canal, String mensaje) {
        try {
            ByteBuffer buf = ByteBuffer.wrap(mensaje.getBytes(UTF8));
            canal.write(buf);
        } catch (IOException ignored) {
        }
        cerrarCanal(canal);
    }

    private void procesarLogin(SocketChannel canal, String datos) {
        InfoCliente info = clientes.get(canal);
        if (info != null) return;

        String linea = extraerLinea(datos);
        if (linea == null) return;

        String[] partes = linea.split("\\|", 2);
        if (partes.length != 2 || !partes[0].equals("L")) {
            enviarErrorYDesconectar(canal, "E|Formato de login invalido. Use: L|nickname\n");
            return;
        }

        String nickname = partes[1].trim();
        if (nickname.isEmpty()) {
            enviarErrorYDesconectar(canal, "E|Nickname no puede estar vacio\n");
            return;
        }

        for (InfoCliente existente : clientes.values()) {
            if (existente.nickname.equalsIgnoreCase(nickname)) {
                enviarErrorYDesconectar(canal, "E|Nickname '" + nickname + "' ya esta en uso\n");
                return;
            }
        }

        info = new InfoCliente(nickname);
        clientes.put(canal, info);
        salas.get(SALA_GENERAL).add(canal);

        System.out.println("[" + nickname + "] se ha conectado.");
        encolarMensaje(canal, "S|Bienvenido " + nickname + ". Estas en la sala '" + SALA_GENERAL + "'\n");
        broadcastSala(SALA_GENERAL, "S|" + nickname + " se ha unido a la sala\n", canal);
        encolarMensaje(canal, "S|Comandos: /salas  /crear <nombre>  /unirse <nombre>  /salir\n");

        String resto = extraerResto(datos, linea);
        if (!resto.isEmpty()) {
            info.bufferLectura.append(resto);
            procesarBuffer(canal, info);
        }
    }

    private void procesarBuffer(SocketChannel canal, InfoCliente info) {
        while (true) {
            String linea = extraerLinea(info.bufferLectura.toString());
            if (linea == null) break;

            int idx = info.bufferLectura.indexOf("\n");
            info.bufferLectura.delete(0, idx + 1);
            procesarComando(canal, info, linea);
        }
    }

    private void procesarComando(SocketChannel canal, InfoCliente info, String linea) {
        if (linea.isEmpty()) return;

        String[] partes = linea.split("\\|", 3);

        switch (partes[0]) {
            case "M": {
                if (partes.length < 2) {
                    encolarMensaje(canal, "E|Formato: M|contenido del mensaje\n");
                    return;
                }
                String contenido = partes[1];
                String prefijo = "M|" + info.salaActual + "|" + info.nickname + "|" + contenido + "\n";
                broadcastSala(info.salaActual, prefijo, null);
                System.out.println("[" + info.salaActual + "] " + info.nickname + ": " + contenido);
                break;
            }
            case "CR": {
                if (partes.length < 2) {
                    encolarMensaje(canal, "E|Formato: CR|nombre_sala\n");
                    return;
                }
                String nombreSala = partes[1].trim();
                if (nombreSala.isEmpty()) {
                    encolarMensaje(canal, "E|El nombre de la sala no puede estar vacio\n");
                    return;
                }
                if (salas.containsKey(nombreSala)) {
                    encolarMensaje(canal, "E|La sala '" + nombreSala + "' ya existe\n");
                    return;
                }
                salas.put(nombreSala, new LinkedHashSet<>());
                encolarMensaje(canal, "S|Sala '" + nombreSala + "' creada\n");
                System.out.println("Sala '" + nombreSala + "' creada por " + info.nickname);
                break;
            }
            case "JR": {
                if (partes.length < 2) {
                    encolarMensaje(canal, "E|Formato: JR|nombre_sala\n");
                    return;
                }
                String nombreSala = partes[1].trim();
                if (!salas.containsKey(nombreSala)) {
                    encolarMensaje(canal, "E|La sala '" + nombreSala + "' no existe\n");
                    return;
                }
                String salaVieja = info.salaActual;
                salas.get(salaVieja).remove(canal);
                info.salaActual = nombreSala;
                salas.get(nombreSala).add(canal);
                encolarMensaje(canal, "S|Te has unido a la sala '" + nombreSala + "'\n");
                broadcastSala(nombreSala, "S|" + info.nickname + " se ha unido a la sala\n", canal);
                broadcastSala(salaVieja, "S|" + info.nickname + " ha salido de la sala\n", null);
                System.out.println("[" + info.nickname + "] cambio de '" + salaVieja + "' a '" + nombreSala + "'");
                break;
            }
            case "LR": {
                StringBuilder sb = new StringBuilder("LR|");
                boolean primero = true;
                for (String s : salas.keySet()) {
                    if (!primero) sb.append(",");
                    sb.append(s);
                    if (info.salaActual.equals(s)) {
                        sb.append("(*)");
                    }
                    primero = false;
                }
                sb.append("\n");
                encolarMensaje(canal, sb.toString());
                break;
            }
            case "LU": {
                StringBuilder sb = new StringBuilder("LU|");
                Set<SocketChannel> miembros = salas.get(info.salaActual);
                boolean primero = true;
                for (SocketChannel miembro : miembros) {
                    InfoCliente ic = clientes.get(miembro);
                    if (ic != null) {
                        if (!primero) sb.append(",");
                        sb.append(ic.nickname);
                        if (miembro == canal) sb.append("(tu)");
                        primero = false;
                    }
                }
                sb.append("\n");
                encolarMensaje(canal, sb.toString());
                break;
            }
            case "Q": {
                desconectarCliente(canal);
                break;
            }
            default: {
                encolarMensaje(canal, "E|Comando desconocido: " + partes[0] + "\n");
                break;
            }
        }
    }

    private void broadcastSala(String sala, String mensaje, SocketChannel excepto) {
        Set<SocketChannel> miembros = salas.get(sala);
        if (miembros == null) return;

        for (SocketChannel miembro : miembros) {
            if (miembro == excepto || !miembro.isOpen()) continue;
            encolarMensaje(miembro, mensaje);
        }
    }

    private void encolarMensaje(SocketChannel canal, String mensaje) {
        if (canal == null || !canal.isOpen()) return;

        byte[] bytes = mensaje.getBytes(UTF8);
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        InfoCliente info = clientes.get(canal);
        if (info == null) {return;}

        info.colaEscritura.add(buf);

        SelectionKey key = canal.keyFor(selector);
        if (key != null && key.isValid()) {
            key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
        }
        selector.wakeup();
    }

    private void escribirCliente(SelectionKey key) throws IOException {
        SocketChannel canal = (SocketChannel) key.channel();
        InfoCliente info = clientes.get(canal);

        if (info == null) {
            key.interestOps(SelectionKey.OP_READ);
            return;
        }

        int totalEscrito = 0;
        while (!info.colaEscritura.isEmpty()) {
            ByteBuffer buf = info.colaEscritura.peek();
            try {
                int escritos = canal.write(buf);
                totalEscrito += escritos;
            } catch (IOException e) {
                desconectarCliente(canal);
                return;
            }

            if (buf.hasRemaining()) {
                break;
            }
            info.colaEscritura.poll();
        }

        if (info.colaEscritura.isEmpty()) {
            key.interestOps(SelectionKey.OP_READ);
        }
    }

    private void desconectarCliente(SocketChannel canal) {
        InfoCliente info = clientes.get(canal);
        if (info == null) {
            cerrarCanal(canal);
            return;
        }

        String nickname = info.nickname;
        System.out.println("[" + nickname + "] se ha desconectado.");

        for (Set<SocketChannel> miembros : salas.values()) {
            miembros.remove(canal);
        }

        clientes.remove(canal);
        cerrarCanal(canal);

        broadcastSala(info.salaActual, "S|" + nickname + " ha abandonado el chat\n", null);

        limpiarSalasVacias();
    }

    private void limpiarSalasVacias() {
        List<String> aEliminar = new ArrayList<>();
        for (Map.Entry<String, Set<SocketChannel>> entry : salas.entrySet()) {
            if (entry.getValue().isEmpty() && !entry.getKey().equals(SALA_GENERAL)) {
                aEliminar.add(entry.getKey());
            }
        }
        for (String sala : aEliminar) {
            salas.remove(sala);
            System.out.println("Sala '" + sala + "' eliminada (vacia).");
        }
    }

    private void cerrarCanal(SocketChannel canal) {
        try {
            SelectionKey key = canal.keyFor(selector);
            if (key != null) key.cancel();
            canal.close();
        } catch (IOException ignored) {
        }
    }

    private String extraerLinea(String texto) {
        int idx = texto.indexOf('\n');
        if (idx == -1) return null;
        return texto.substring(0, idx).replace("\r", "");
    }

    private String extraerResto(String texto, String linea) {
        int idx = texto.indexOf('\n');
        if (idx == -1) return "";
        return texto.substring(idx + 1);
    }

    public void detener() {
        corriendo = false;
        try {
            for (SocketChannel canal : clientes.keySet()) {
                cerrarCanal(canal);
            }
            clientes.clear();
            salas.clear();
            canalServidor.close();
            selector.close();
        } catch (IOException ignored) {
        }
        System.out.println("Servidor detenido.");
    }

    public static void main(String[] args) {
        try {
            ServidorChatNIO servidor = new ServidorChatNIO();
            Runtime.getRuntime().addShutdownHook(new Thread(servidor::detener));
            servidor.iniciar();
        } catch (IOException e) {
            System.err.println("Error al iniciar el servidor: " + e.getMessage());
            e.printStackTrace();
        }
    }
}
