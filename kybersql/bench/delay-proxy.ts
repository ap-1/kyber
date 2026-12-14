// A TCP proxy that holds every byte from the client back by DELAY_MS before passing it on: in front of a
// synchronous standby's connection (pg_receivewal --synchronous), its flush reports reach the primary that
// much later, as a standby in another zone's would. Usage: node bench/delay-proxy.ts <listen port> <target port>
import net from "node:net";

const [listen, target] = process.argv.slice(2).map(Number);
const delay = Number(process.env.DELAY_MS ?? 2);
if (!listen || !target) throw new Error("usage: delay-proxy.ts <listen port> <target port>");
net
  .createServer({ noDelay: true }, (client) => {
    const server = net.connect({ port: target!, host: "127.0.0.1", noDelay: true });
    client.on("data", (chunk) => setTimeout(() => server.write(chunk), delay));
    server.on("data", (chunk) => client.write(chunk));
    const end = () => {
      client.destroy();
      server.destroy();
    };
    client.on("close", end).on("error", end);
    server.on("close", end).on("error", end);
  })
  .listen(listen!, "127.0.0.1", () => console.log(`delaying ${listen} -> ${target} by ${delay} ms`));
