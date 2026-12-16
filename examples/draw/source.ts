// `node --import ./source.ts <script>`: kybersql from its source in this checkout, as the build and the type check
// take it (vite.config.ts says why), never from a kybersql/dist built at some other commit.
import { registerHooks } from 'node:module';

const source = new URL('../../kybersql/src/index.ts', import.meta.url).href;
registerHooks({ resolve: (specifier, context, next) => (specifier === 'kybersql' ? { url: source, shortCircuit: true } : next(specifier, context)) });
