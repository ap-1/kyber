// A separate writer prevents local echo or a shared query cache from ending the timer.
export async function documents(mode, run, size) {
  if (mode === "convex") {
    const { ConvexClient } = await import("convex/browser");
    const { anyApi } = await import("convex/server");
    const url = process.env.CONVEX_BENCH_URL;
    if (!url) throw new Error("Missing CONVEX_BENCH_URL");
    // Use two persistent subscriptions to avoid handing the observer a pooled
    // HTTP connection previously used by the writer.
    const writer = new ConvexClient(url);
    const api = anyApi.scores;
    let observer;
    const ids = [];
    return {
      async seed() {
        for (let start = 1; start <= 5000; start += 250) {
          ids.push(...await writer.mutation(api.seed, { run, start }));
        }
      },
      listen(emit, fail) {
        observer = new ConvexClient(url);
        observer.onUpdate(api.top, { run, size }, emit, fail);
      },
      update: (id, name) => writer.mutation(api.update, { player: ids[id - 1], name }),
      async close() {
        await observer?.close();
        try {
          for (let i = 0; i < ids.length; i += 250) {
            await writer.mutation(api.remove, { players: ids.slice(i, i + 250) });
          }
        } finally {
          await writer.close();
        }
      },
    };
  }
  const { Firestore } = await import("@google-cloud/firestore");
  const projectId = process.env.FIRESTORE_EMULATOR_HOST ? "demo-rooms" : process.env.FIRESTORE_BENCH_PROJECT;
  if (!projectId) throw new Error("Missing FIRESTORE_EMULATOR_HOST or FIRESTORE_BENCH_PROJECT");
  const writer = new Firestore({ projectId });
  const reader = new Firestore({ projectId });
  const scores = writer.collection(run);
  let unsubscribe;
  return {
    async seed() {
      for (let start = 1; start <= 5000; start += 400) {
        const batch = writer.batch();
        for (let id = start; id < start + 400 && id <= 5000; id++) {
          batch.create(scores.doc(String(id)), { id, name: "player-" + id, points: 5001 - id });
        }
        await batch.commit();
      }
    },
    listen(emit, fail) {
      unsubscribe = reader.collection(run).orderBy("points", "desc").limit(size)
        .onSnapshot((snapshot) => emit(snapshot.docs.map((d) => d.data())), fail);
    },
    update: (id, name) => scores.doc(String(id)).update(name ? { name } : { points: 0 }),
    async close() {
      unsubscribe?.();
      try {
        await writer.recursiveDelete(scores);
      } finally {
        await Promise.all([writer.terminate(), reader.terminate()]);
      }
    },
  };
}
