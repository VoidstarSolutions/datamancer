import js from "@eslint/js";
import globals from "globals";
import solid from "eslint-plugin-solid/configs/typescript";
import tseslint from "typescript-eslint";

const inlineStyleMessage =
  "Inline style is allowed only to set CSS custom properties (--*).";

export default tseslint.config(
  {
    ignores: ["dist/", "node_modules/", "src-tauri/", "core/"],
  },
  js.configs.recommended,
  {
    files: ["**/*.{ts,tsx}"],
    extends: [tseslint.configs.recommendedTypeChecked],
    languageOptions: {
      globals: globals.browser,
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
  },
  {
    files: ["src/**/*.{ts,tsx}"],
    ...solid,
    languageOptions: {
      ...solid.languageOptions,
      globals: globals.browser,
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
    rules: {
      ...solid.rules,
      "no-restricted-syntax": [
        "error",
        {
          selector:
            "JSXAttribute[name.name='style'] > JSXExpressionContainer > :not(ObjectExpression)",
          message: inlineStyleMessage,
        },
        {
          selector: "JSXAttribute[name.name='style'] > Literal",
          message: inlineStyleMessage,
        },
        {
          selector:
            "JSXAttribute[name.name='style'] > JSXExpressionContainer > ObjectExpression > SpreadElement",
          message: inlineStyleMessage,
        },
        {
          selector:
            "JSXAttribute[name.name='style'] > JSXExpressionContainer > ObjectExpression > Property:not([key.type='Literal'][key.value=/^--/])",
          message: inlineStyleMessage,
        },
      ],
      "no-restricted-imports": [
        "error",
        {
          patterns: [
            {
              group: ["@tauri-apps/api", "@tauri-apps/api/*"],
              message: "Only src/ipc.ts imports the Tauri API.",
            },
          ],
        },
      ],
    },
  },
  {
    files: ["src/ipc.ts"],
    rules: { "no-restricted-imports": "off" },
  },
  {
    // Tests may import the Tauri mocks and nothing else from the package.
    files: ["src/**/*.test.{ts,tsx}"],
    rules: {
      "no-restricted-imports": [
        "error",
        {
          patterns: [
            {
              regex: "^@tauri-apps/api(?!/mocks$)",
              message: "Tests may import only @tauri-apps/api/mocks.",
            },
          ],
        },
      ],
    },
  },
  {
    files: ["**/*.config.{js,ts}"],
    extends: [tseslint.configs.disableTypeChecked],
    languageOptions: { globals: globals.node },
  },
);
