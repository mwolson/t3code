import { describe, expect, it } from "vite-plus/test";

import { workspaceFileDownloadKind } from "./filePath";

describe("ThreadFileScreen downloads", () => {
  const unreadable = {
    binaryRead: false,
    decodedTextPending: false,
    fileExists: false,
    fileContents: null,
    hasAssetPreview: false,
  };

  it("waits for text decoding before offering the binary fallback", () => {
    const binary = { ...unreadable, binaryRead: true };
    expect(workspaceFileDownloadKind({ ...binary, decodedTextPending: true })).toBeNull();
    expect(workspaceFileDownloadKind(binary)).toBe("binary");
    expect(workspaceFileDownloadKind({ ...binary, fileContents: "你好，世界" })).toBe("preview");
  });

  it("distinguishes an empty text file from a missing file or a failed read", () => {
    expect(workspaceFileDownloadKind(unreadable)).toBeNull();
    const empty = { ...unreadable, fileContents: "" };
    expect(workspaceFileDownloadKind(empty)).toBeNull();
    expect(workspaceFileDownloadKind({ ...empty, fileExists: true })).toBe("preview");
    expect(workspaceFileDownloadKind({ ...unreadable, hasAssetPreview: true })).toBe("preview");
  });
});
