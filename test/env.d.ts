import type { Chat } from '../src/chat';

declare global {
  namespace Cloudflare {
    interface Env {
      CHAT: DurableObjectNamespace<Chat>;
      SIM_SPEED: string;
    }
  }
}
export {};
