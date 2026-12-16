import { Link, Route, Routes } from "react-router";
import JobBrowser from "./components/JobBrowser";
import RunReport from "./components/RunReport";

export default function App() {
  return (
    <div className="viz-root app">
      <nav className="top-nav" aria-label="emrscope">
        <Link to="/" className="brand">emrscope</Link>
        <span className="muted">Is this Spark run efficient?</span>
      </nav>
      <Routes>
        <Route path="/" element={<JobBrowser />} />
        <Route path="/runs/:runKey" element={<RunReport />} />
        <Route path="*" element={
          <main className="page"><p>Page not found. <Link to="/">All runs</Link></p></main>
        } />
      </Routes>
    </div>
  );
}
