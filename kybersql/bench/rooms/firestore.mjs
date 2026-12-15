import { Firestore } from "@google-cloud/firestore";
import { join } from "./workload.mjs";

export async function open(mode, id) {
  const projectId = process.env.FIRESTORE_EMULATOR_HOST ? "demo-rooms" : process.env.FIRESTORE_BENCH_PROJECT;
  if (!projectId) throw new Error("Set FIRESTORE_EMULATOR_HOST or FIRESTORE_BENCH_PROJECT");
  const writer = new Firestore({ projectId });
  const reader = new Firestore({ projectId });
  const authors = id + "_authors";
  const rooms = id + "_rooms";
  let unsubscribe;
  return {
    async seed(data) {
      const documents = [
        ...data.authors.map((a) => [authors, a]),
        ...data.rooms.map((messages, room) => [rooms, { id: room, messages }]),
      ];
      for (let i = 0; i < documents.length; i += 400) {
        const batch = writer.batch();
        for (const [collection, value] of documents.slice(i, i + 400)) {
          batch.create(writer.collection(collection).doc(String(value.id)), value);
        }
        await batch.commit();
      }
    },
    async listen(emit, fail) {
      // One observer has all the rooms open. Read their fixed membership once
      // and share a single author listener instead of watching each author per room.
      const messages = reader.collection(rooms).get();
      let apply;
      const first = Promise.withResolvers();
      unsubscribe = reader.collection(authors).onSnapshot((snapshot) => {
        if (!apply) first.resolve(snapshot);
        else for (const change of snapshot.docChanges()) apply(change.doc.data());
      }, fail);
      const [posts, names] = await Promise.all([messages, first.promise]);
      const byId = new Map(names.docs.map((doc) => [doc.data().id, doc.data().name]));
      apply = join(posts.docs.flatMap((doc) => doc.data().messages.map((m) => ({ ...m, name: byId.get(m.author) }))), emit);
    },
    rename: (key, name) => writer.collection(authors).doc(String(key)).update({ name }),
    async close() {
      unsubscribe?.();
      try {
        await writer.recursiveDelete(writer.collection(rooms));
        await writer.recursiveDelete(writer.collection(authors));
      } finally {
        await Promise.all([writer.terminate(), reader.terminate()]);
      }
    },
  };
}
