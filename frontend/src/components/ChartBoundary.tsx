// An error boundary for one visual section of the report (health tiles, a finding chart,
// the timeline, a tab): a chart that throws while drawing shows a short note instead, and
// the rest of the report keeps working.
import { Component, type ErrorInfo, type ReactNode } from "react";

export default class ChartBoundary extends Component<{ children: ReactNode }, { failed: boolean }> {
  state = { failed: false };

  static getDerivedStateFromError() {
    return { failed: true };
  }

  componentDidCatch(error: Error, info: ErrorInfo) {
    console.error("Chart failed to draw", error, info.componentStack);
  }

  render() {
    return this.state.failed
      ? <p className="empty" role="status">This chart could not be drawn</p>
      : this.props.children;
  }
}
