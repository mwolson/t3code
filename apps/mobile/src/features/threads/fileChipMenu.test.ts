import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";

import { fileChipMenu, fileChipShareSource, resolveFileChipTarget } from "./fileChipMenu";

describe("resolveFileChipTarget", () => {
  it("resolves a workspace-relative link to both paths", () => {
    expect(resolveFileChipTarget("src/app.ts:12", "/repo")).toEqual({
      fullPath: "/repo/src/app.ts",
      relativePath: "src/app.ts",
    });
  });
});

describe("file chip downloads", () => {
  const threadId = ThreadId.make("thread-1");

  it.each([
    [
      "/tmp/maria-counter/maria-counter-final.mp4",
      "/tmp/maria-counter/maria-counter-final.mp4",
      "video/mp4",
    ],
    [
      "file:///home/mwolson/Downloads/amp-1.7.0.apk",
      "/home/mwolson/Downloads/amp-1.7.0.apk",
      "application/octet-stream",
    ],
    [
      "file:///home/mwolson/Downloads/Alairo-AMP-1.7.0-2611241529-Val.ipa",
      "/home/mwolson/Downloads/Alairo-AMP-1.7.0-2611241529-Val.ipa",
      "application/octet-stream",
    ],
    ["/tmp/archive.7z", "/tmp/archive.7z", "application/octet-stream"],
    ["src/app.ts", "/repo/src/app.ts", "application/octet-stream"],
    ["Makefile", "/repo/Makefile", "application/octet-stream"],
  ])("offers a host download for %s", (href, path, mimeType) => {
    const target = resolveFileChipTarget(href, "/repo")!;
    expect(fileChipMenu(target).actions).toContainEqual({
      id: "save",
      title: "Save or share",
    });
    const libraryMenu = fileChipMenu(target, undefined, {
      resolveLibraryKind: (type) => (type === "video/mp4" ? "video" : null),
    });
    if (mimeType === "video/mp4") {
      expect(libraryMenu.actions).toEqual(
        expect.arrayContaining([
          { id: "save-to-library", title: "Save video" },
          { id: "save", title: "Share" },
        ]),
      );
    } else {
      expect(libraryMenu.actions.some(({ id }) => id === "save-to-library")).toBe(false);
    }
    expect(fileChipShareSource(target, threadId)).toEqual({
      name: path.split("/").at(-1),
      mimeType,
      resource: { _tag: "media-file", threadId, path, disposition: "attachment" },
    });
  });

  it("does not offer downloads for directory links including dotted folder names", () => {
    for (const href of ["docs/My Folder/", "docs/release.v1/", "file:///home/mwolson/Downloads"]) {
      const target = resolveFileChipTarget(href, "/repo")!;
      expect(fileChipShareSource(target, threadId)).toBeNull();
      expect(fileChipMenu(target).actions.some(({ id }) => id === "save")).toBe(false);
    }
  });

  it("omits Save or share when host filesystem read access is unavailable", () => {
    for (const href of ["/tmp/app.apk", "/tmp/video.mp4"]) {
      const target = resolveFileChipTarget(href, "/repo")!;
      const menu = fileChipMenu(target, undefined, {
        canSave: false,
        resolveLibraryKind: (type) => (type === "video/mp4" ? "video" : null),
      });
      expect(menu.actions.some(({ id }) => id === "save" || id === "save-to-library")).toBe(false);
    }
  });
});
