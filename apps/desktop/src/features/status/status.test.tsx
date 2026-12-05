import { fireEvent, render, screen } from "@solidjs/testing-library";
import { afterEach, describe, expect, it, vi } from "vitest";
import { status } from "../../fixtures/status.sample";
import { providerStateLabel } from "../../labels";
import { Button } from "../../ui/Button";
import { ConnectionBanner } from "./ConnectionBanner";
import { ModeBadge } from "./ModeBadge";
import badgeStyles from "./ModeBadge.module.css";
import { Notices } from "./Notices";
import { StatusBar } from "./StatusBar";

afterEach(() => {
  vi.useRealTimers();
});

describe("ModeBadge", () => {
  it("says PAPER, LIVE or MODE NOT REPORTED", () => {
    // The CSS module's own class names, each defined and each different.
    const cls = (name: string | undefined): string => {
      if (!name) throw new Error("a badge class is missing");
      return name;
    };
    const badge = cls(badgeStyles.badge);
    const paperClass = cls(badgeStyles.paper);
    const liveClass = cls(badgeStyles.live);
    const unknownClass = cls(badgeStyles.notReported);
    expect(new Set([paperClass, liveClass, unknownClass]).size).toBe(3);

    const paper = render(() => <ModeBadge mode="paper" />);
    const paperBadge = screen.getByText("PAPER");
    expect(paperBadge).toHaveClass(badge, paperClass);
    expect(paperBadge).not.toHaveClass(liveClass);
    paper.unmount();

    const live = render(() => <ModeBadge mode="live" />);
    const liveBadge = screen.getByText("LIVE");
    expect(liveBadge).toHaveClass(badge, liveClass);
    expect(liveBadge).not.toHaveClass(paperClass);
    live.unmount();

    render(() => <ModeBadge mode="not_reported" />);
    const unknown = screen.getByText("MODE NOT REPORTED");
    expect(unknown).toHaveAttribute(
      "title",
      "This daemon does not report paper or live.",
    );
    expect(unknown).toHaveClass(unknownClass);
    expect(unknown).not.toHaveClass(liveClass);
  });
});

describe("ConnectionBanner", () => {
  it("tells first connect from loss", () => {
    const onRetry = vi.fn();
    const first = render(() => (
      <ConnectionBanner
        connection={{ state: "connecting", attempt: 1, afterLoss: false }}
        onRetry={onRetry}
      />
    ));
    expect(
      screen.getByText("Connecting to the datamancer daemon…"),
    ).toBeInTheDocument();
    first.unmount();

    render(() => (
      <ConnectionBanner
        connection={{
          state: "waiting",
          attempt: 3,
          retryInSecs: 4,
          afterLoss: true,
          reason: "not ready",
        }}
        onRetry={onRetry}
      />
    ));
    const alert = screen.getByRole("alert");
    expect(alert).toHaveTextContent("Lost the connection to the daemon.");
    expect(alert).not.toHaveTextContent("Cannot reach the daemon");
    expect(alert).toHaveTextContent("Trying again in 4 s (attempt 3).");
    fireEvent.click(screen.getByRole("button", { name: "Retry now" }));
    expect(onRetry).toHaveBeenCalledTimes(1);
  });

  it("a clicked button takes focus itself", () => {
    render(() => (
      <ConnectionBanner
        connection={{ state: "refused", reason: "x" }}
        onRetry={() => undefined}
      />
    ));
    const button = screen.getByRole("button", { name: "Retry" });
    expect(document.activeElement).not.toBe(button);
    fireEvent.click(button);
    expect(document.activeElement).toBe(button);
  });

  it("refused shows the reason and a Retry button", () => {
    const onRetry = vi.fn();
    render(() => (
      <ConnectionBanner
        connection={{ state: "refused", reason: "bad key" }}
        onRetry={onRetry}
      />
    ));
    expect(screen.getByText("Cannot connect: bad key")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledTimes(1);
  });

  it("connected shows no banner", () => {
    render(() => (
      <ConnectionBanner
        connection={{ state: "connected", daemonVersion: "0.9.0" }}
        onRetry={() => undefined}
      />
    ));
    expect(screen.queryByRole("alert")).toBeNull();
    expect(screen.queryByRole("button")).toBeNull();
  });
});

describe("Button", () => {
  it("is a real button that focuses itself and calls its handler", () => {
    const onClick = vi.fn();
    render(() => <Button onClick={onClick}>Go</Button>);
    const button = screen.getByRole("button", { name: "Go" });
    expect(button.tagName).toBe("BUTTON");
    fireEvent.click(button);
    expect(onClick).toHaveBeenCalledTimes(1);
    expect(document.activeElement).toBe(button);
  });
});

describe("StatusBar", () => {
  it("lists providers with their state", () => {
    render(() => (
      <StatusBar status={status} rowCount={3} lastUpdate={new Date()} />
    ));
    for (const p of status.providers) {
      const text = `${p.provider} ${providerStateLabel(p.state)}`;
      expect(screen.getByText(text, { exact: false })).toBeInTheDocument();
    }
    expect(screen.getByText("daemon 0.9.0")).toBeInTheDocument();
    expect(screen.getByText("2 providers")).toBeInTheDocument();
    expect(screen.getByText("3 rows")).toBeInTheDocument();
    expect(screen.getByText("MODE NOT REPORTED")).toBeInTheDocument();
  });

  it("updated n s ago ticks without a new event and stops on unmount", () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-01-01T00:00:00Z"));
    const view = render(() => (
      <StatusBar status={status} rowCount={1} lastUpdate={new Date()} />
    ));
    expect(screen.getByText("updated 0 s ago")).toBeInTheDocument();
    vi.advanceTimersByTime(5000);
    expect(screen.getByText("updated 5 s ago")).toBeInTheDocument();
    view.unmount();
    expect(vi.getTimerCount()).toBe(0);
  });

  it("says so when nothing has arrived", () => {
    render(() => <StatusBar status={status} rowCount={0} lastUpdate={null} />);
    expect(screen.getByText("no updates yet")).toBeInTheDocument();
  });

  it("shows the views error", () => {
    render(() => (
      <StatusBar
        status={{ ...status, viewsError: "disk full" }}
        rowCount={0}
        lastUpdate={null}
      />
    ));
    expect(
      screen.getByText(
        "Saved views could not be read (disk full). Changes are kept until the app closes and are not saved.",
      ),
    ).toBeInTheDocument();
  });

  it("shows a failed save of the views", () => {
    render(() => (
      <StatusBar
        status={{ ...status, saveError: "disk full" }}
        rowCount={0}
        lastUpdate={null}
      />
    ));
    expect(
      screen.getByText(
        "Saved views could not be written (disk full). Changes are kept until the app closes; the next change tries again.",
      ),
    ).toBeInTheDocument();
  });

  it("shows no connection text, and an unreported daemon version is omitted", () => {
    render(() => (
      <StatusBar
        status={{
          ...status,
          connection: { state: "connecting", attempt: 1, afterLoss: false },
        }}
        rowCount={0}
        lastUpdate={null}
      />
    ));
    expect(screen.queryByText(/^daemon /)).toBeNull();
  });
});

describe("Notices", () => {
  it("shows the words exactly and clears per provider", () => {
    const onClear = vi.fn();
    render(() => <Notices notices={status.notices} onClear={onClear} />);
    expect(screen.getByText("symbol limit exceeded")).toBeInTheDocument();
    expect(screen.getByText("alpaca")).toBeInTheDocument();
    const clear = screen.getByRole("button", { name: /clear/i });
    fireEvent.click(clear);
    expect(onClear).toHaveBeenCalledExactlyOnceWith("alpaca");
    expect(document.activeElement).toBe(clear);
  });

  it("renders nothing without notices", () => {
    const { container } = render(() => (
      <Notices notices={[]} onClear={() => undefined} />
    ));
    expect(container).toBeEmptyDOMElement();
  });
});
