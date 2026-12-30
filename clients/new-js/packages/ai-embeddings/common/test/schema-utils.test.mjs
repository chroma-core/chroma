import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { getAvailableSchemas, getSchemaInfo } from "../dist/index.mjs";

describe("schema-utils", () => {
  it("excludes base-schema from getAvailableSchemas", () => {
    const schemas = getAvailableSchemas();
    assert.equal(schemas.includes("base-schema"), false);
    assert.equal(schemas.includes("openai"), true);
  });

  it("excludes base-schema from getSchemaInfo", () => {
    const schemaInfo = getSchemaInfo();
    assert.equal("base-schema" in schemaInfo, false);
    assert.equal("openai" in schemaInfo, true);
  });
});
