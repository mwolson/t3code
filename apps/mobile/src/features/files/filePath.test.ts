import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProjectReadFileError } from "@t3tools/contracts/project";
import { describe, expect, it } from "vite-plus/test";

import {
  fileRoutePathSegments,
  isBinaryFileReadError,
  resolveFileLinkPath,
  resolveMarkdownFileLinkPath,
  resolveWorkspaceRelativeFilePath,
  workspaceFileDownloadResource,
  workspaceFileMimeType,
} from "./filePath";

describe("resolveFileLinkPath", () => {
  it.each([
    ["/home/maria/project", "~/.agents/AGENTS.md", "/home/maria/.agents/AGENTS.md"],
    ["C:\\Users\\maria\\project", "~\\.agents\\AGENTS.md", "C:\\Users\\maria\\.agents\\AGENTS.md"],
  ])("expands a home link from %s", (cwd, path, expected) => {
    expect(resolveFileLinkPath(cwd, path)).toBe(expected);
    expect(fileRoutePathSegments(expected).join("/")).toBe(expected);
  });

  it("resolves a ../ link above the workspace root like web, but not above /", () => {
    expect(resolveFileLinkPath("/repo/apps/web", "../../packages/shared/src/x.ts")).toBe(
      "/repo/packages/shared/src/x.ts",
    );
    expect(resolveFileLinkPath("/repo/apps/web", "../../../../x.ts")).toBeNull();
  });
});

describe("resolveMarkdownFileLinkPath", () => {
  it("collapses ../ in a link relative to the markdown file's folder", () => {
    expect(resolveMarkdownFileLinkPath("/repo", "/repo/docs/internals", "../operations/a.md")).toBe(
      "/repo/docs/operations/a.md",
    );
  });

  it("keeps an absolute link's ../ for the filesystem to resolve", () => {
    expect(
      resolveMarkdownFileLinkPath("/repo", "/repo/docs", "/tmp/artifacts/link/../only.txt"),
    ).toBe("/tmp/artifacts/link/../only.txt");
  });
});

describe("resolveWorkspaceRelativeFilePath", () => {
  it("converts absolute paths inside the workspace", () => {
    expect(
      resolveWorkspaceRelativeFilePath("/Users/julius/repo", "/Users/julius/repo/src/main.ts"),
    ).toBe("src/main.ts");
    expect(resolveWorkspaceRelativeFilePath("C:\\repo", "c:\\repo\\src\\main.ts")).toBe(
      "src/main.ts",
    );
  });

  it("rejects paths outside the workspace", () => {
    expect(resolveWorkspaceRelativeFilePath("/repo", "/other/main.ts")).toBeNull();
    expect(resolveWorkspaceRelativeFilePath("/repo", "../other/main.ts")).toBeNull();
    expect(resolveWorkspaceRelativeFilePath("/repo", "/repo/../outside.txt")).toBeNull();
    expect(resolveWorkspaceRelativeFilePath(null, "/repo/main.ts")).toBeNull();
  });
});

describe("workspace file download helpers", () => {
  it("recognizes binary_file read errors only", () => {
    const binaryError = new ProjectReadFileError({
      cwd: "/repo",
      relativePath: "/home/mwolson/Downloads/amp-1.7.0.apk",
      failure: "binary_file",
    });
    const missingError = new ProjectReadFileError({
      cwd: "/repo",
      relativePath: "/home/mwolson/Downloads/missing.apk",
      failure: "operation_failed",
    });
    expect(isBinaryFileReadError(binaryError)).toBe(true);
    expect(isBinaryFileReadError(missingError)).toBe(false);
    expect(isBinaryFileReadError(new Error("binary_file"))).toBe(false);
  });

  it("builds attachment download resources for thread and draft files", () => {
    const threadId = ThreadId.make("thread-1");
    expect(
      workspaceFileDownloadResource({
        threadId,
        cwd: "/repo",
        targetPath: "/home/mwolson/Downloads/amp-1.7.0.apk",
      }),
    ).toEqual({
      _tag: "media-file",
      threadId,
      path: "/home/mwolson/Downloads/amp-1.7.0.apk",
      disposition: "attachment",
    });
    expect(
      workspaceFileDownloadResource({
        threadId: null,
        cwd: "/repo",
        targetPath: "/home/mwolson/Downloads/amp-1.7.0.apk",
      }),
    ).toEqual({
      _tag: "draft-workspace-file",
      cwd: "/repo",
      path: "/home/mwolson/Downloads/amp-1.7.0.apk",
      disposition: "attachment",
    });
  });

  it("derives download MIME types from the basename rather than dot directories", () => {
    expect(workspaceFileMimeType("/home/mwolson/Downloads/amp-1.7.0.apk")).toBe(
      "application/octet-stream",
    );
    expect(workspaceFileMimeType("/home/mwolson/.t3/binary")).toBe("application/octet-stream");
    expect(workspaceFileMimeType("/home/mwolson/Downloads/report.pdf")).toBe("application/pdf");
  });
});
