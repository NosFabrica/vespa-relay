/** NIP-07: what a signing extension puts on the page. */
interface Window {
  nostr?: {
    getPublicKey(): Promise<string>;
    signEvent(event: object): Promise<any>;
    nip44?: { decrypt(pubkey: string, ciphertext: string): Promise<string> };
  };
}

/** The search box: a contenteditable that searchfield.js gives an input's `value` and `select()`. */
interface SearchField extends HTMLElement {
  value: string;
  select(): void;
}

/** Every listener that asks its target for an ancestor is delegated from the document, so the target is an element. */
interface EventTarget {
  closest?(selector: string): HTMLElement | null;
}
