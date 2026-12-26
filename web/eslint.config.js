// Correctness only: names that do not exist and names nobody uses. Style is not a rule here.
import js from "@eslint/js";
import globals from "globals";

const rules = {
  ...js.configs.recommended.rules,
  // A `catch (e) {}` is how the pages say a failure costs nothing; the name goes unused by design.
  "no-unused-vars": ["error", { args: "after-used", argsIgnorePattern: "^_", caughtErrors: "none", ignoreRestSiblings: true }],
  // An initial value that every path replaces says what the name holds.
  "no-useless-assignment": "off",
  // query.js matches ZWJ and variation selectors as code points of their own.
  "no-misleading-character-class": "off",
  "no-empty": ["error", { allowEmptyCatch: true }],
};

export default [
  { ignores: ["build/", "node_modules/"] },
  { files: ["src/main/resources/**/*.js"], languageOptions: { globals: globals.browser }, rules },
  { files: ["src/test/**/*.mjs", "*.js"], languageOptions: { globals: { ...globals.node, ...globals.browser } }, rules },
];
