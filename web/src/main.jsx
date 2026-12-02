import { useState } from 'react'
import { createRoot } from 'react-dom/client'
import { ArrowRight, ArrowUpRight, Check, CheckCircle2, Cpu, Database, FileCode, Mail, Table2 } from 'lucide-react'
import '@fontsource-variable/geist'
import '@fontsource-variable/geist-mono'
import './style.css'

const demo = 'https://demo.pgderive.com/'
const repository = 'https://github.com/jlerche/pgderive'
const sqlSupport = repository + '/blob/main/engine/docs/postgres-capabilities.md'
const contactEmail = import.meta.env.VITE_CONTACT_EMAIL
const workflow = [
  { icon: Database, label: 'PostgreSQL WAL', title: 'Read committed changes', text: 'Capture source changes from PostgreSQL logical replication in transaction order.' },
  { icon: Cpu, label: 'Pgderive engine', title: 'Compute what changed', text: 'Apply each transaction to retained query state and compute the affected result rows.' },
  { icon: Table2, label: 'PostgreSQL sink', title: 'Publish results', text: 'Write result changes and durable progress together in PostgreSQL.' },
]
const guarantees = [
  ['Transaction boundaries', 'Results reflect complete committed source transactions in order. Reads see the old result or the newly committed result.'],
  ['Durable progress', 'Pgderive commits result updates and their source position together before acknowledging progress to PostgreSQL.'],
  ['Restart recovery', 'The worker resumes from its durable checkpoint and replays the changes needed to catch up.'],
]

function Wordmark() {
  return (
    <span className="wordmark">
      <span className="pgderive-mark" aria-hidden="true"><i /><i /><i /></span>
      Pgderive
    </span>
  )
}

function Example() {
  return (
    <figure className="example card" id="example">
      <figcaption><span className="with-icon"><FileCode aria-hidden="true" />revenue_by_customer.sql</span><span>PostgreSQL</span></figcaption>
      <pre><code><b>SELECT</b> customer_id,{'\n'}{'  '}<b>SUM</b>(amount_cents){'\n'}{'    '}<b>AS</b> revenue_cents{'\n'}<b>FROM</b> orders{'\n'}<b>GROUP BY</b> customer_id;</code></pre>
      <p className="source-change"><strong className="badge">INSERT</strong><span>New order · Customer 1042 · $25.00</span></p>
      <div className="result">
        <div className="result-label">Result table · Revenue in cents</div>
        <table aria-label="Revenue by customer before and after the order">
          <thead>
            <tr><th scope="col">customer_id</th><th scope="col">Before</th><th scope="col">After</th></tr>
          </thead>
          <tbody>
            <tr className="changed">
              <th scope="row">1042</th><td>18400</td><td>20900 <span className="delta">+2500</span></td>
            </tr>
            <tr><th scope="row">1089</th><td>9600</td><td>9600</td></tr>
          </tbody>
        </table>
      </div>
    </figure>
  )
}

function EarlyAccess() {
  const [status, setStatus] = useState('')
  const success = status === 'You’re on the list.'

  async function subscribe(event) {
    event.preventDefault()
    const form = event.currentTarget
    const body = new URLSearchParams(new FormData(form))
    setStatus('Submitting…')
    try {
      const response = await fetch('/api/early-access', { method: 'POST', body })
      if (response.status === 204) {
        form.reset()
        setStatus('You’re on the list.')
      } else if (response.status === 429) {
        setStatus('Too many attempts. Try again in a minute.')
      } else if (response.status === 400) {
        setStatus('Enter a valid email address.')
      } else {
        setStatus('Signup failed. Please try again.')
      }
    } catch {
      setStatus('Signup failed. Please try again.')
    }
  }

  return (
    <section id="early-access" className="site early-access card" aria-labelledby="early-access-title">
      <div>
        <h2 id="early-access-title">Get early access</h2>
        <p>Join the list for launch updates and early access invitations.</p>
      </div>
      <form onSubmit={subscribe}>
        <label htmlFor="signup-email">Email address</label>
        <div className="signup-fields">
          <span className="email-field"><Mail aria-hidden="true" /><input id="signup-email" name="email" type="email" autoComplete="email" placeholder="you@company.com" aria-describedby="signup-privacy" maxLength={254} required /></span>
          <button className="button" type="submit" disabled={status === 'Submitting…'}>Join the waitlist</button>
        </div>
        <p id="signup-privacy">Only launch updates and invitations. No spam.</p>
        <p className={success ? "signup-success with-icon" : undefined} role="status">{success && <CheckCircle2 aria-hidden="true" />}{status}</p>
      </form>
    </section>
  )
}

function App() {
  return (
    <>
      <header className="site-header">
        <div className="site header-content">
          <a href="/" aria-label="Pgderive home"><Wordmark /></a>
          <nav aria-label="Main navigation">
            <a href="#how-it-works">How it works</a>
            <a className="outline with-icon" href={demo}>Live demo <ArrowUpRight aria-hidden="true" /></a>
            <a className="with-icon github-link" href={repository} aria-label="Pgderive on GitHub"><span className="github-mark" aria-hidden="true" /></a>
          </nav>
        </div>
      </header>
      <main>
        <section className="hero" aria-labelledby="headline">
          <div className="site hero-content">
            <div>
              <a className="badge" href="#early-access">Early access open <ArrowRight aria-hidden="true" /></a>
              <h1 id="headline">Keep your query <span>results current.</span></h1>
              <p className="intro">Pgderive applies committed changes to your query results without a full materialized view refresh. Read the result table with ordinary SQL.</p>
              <div className="actions">
                <a className="button" href="#early-access">Get early access <ArrowRight aria-hidden="true" /></a>
                <a className="outline with-icon" href={demo}>Live demo <ArrowUpRight aria-hidden="true" /></a>
              </div>
            </div>
            <Example />
          </div>
        </section>
        <section className="workflow site" id="how-it-works" aria-labelledby="workflow-title">
          <h2 id="workflow-title">From commit to result table</h2>
          <p className="section-description">Follow a committed change through replication, computation, and publication.</p>
          <div className="cards">
            {workflow.map(({ icon: Icon, label, title, text }) => <article className="card" key={label}>
              <span className="step-icon"><Icon aria-hidden="true" /></span>
              <span className="step-label">{label}</span><h3>{title}</h3><p>{text}</p>
            </article>)}
          </div>
        </section>
        <section className="workflow site" aria-labelledby="guarantees-title">
          <h2 id="guarantees-title">What you can rely on</h2>
          <p className="section-description">Result updates and source progress stay consistent across restarts.</p>
          <div className="cards">
            {guarantees.map(([title, text]) => <article className="card" key={title}><h3>{title}</h3><p>{text}</p></article>)}
          </div>
        </section>
        <section className="workflow site requirements" aria-labelledby="requirements-title">
          <h2 id="requirements-title">Run it with PostgreSQL</h2>
          <p className="section-description">Check your source database and query before connecting a worker.</p>
          <div className="cards">
            <article className="card"><h3>Requirements</h3><ul className="checklist">
              <li><Check aria-hidden="true" />PostgreSQL 17</li>
              <li><Check aria-hidden="true" /><code>wal_level=logical</code></li>
              <li><Check aria-hidden="true" />Replication-capable role</li>
              <li><Check aria-hidden="true" /><span>Publication with <code>REPLICA IDENTITY FULL</code> on its source tables</span></li>
            </ul><p>The worker writes results back to PostgreSQL and stores immutable query state in S3-compatible object storage.</p></article>
            <article className="card"><h3>Supported SQL</h3><p>Use supported SELECT queries, including joins and aggregates. See the <a href={sqlSupport}>SQL support contract</a> for the supported forms and limits.</p></article>
            <article className="card"><h3>Materialized views and triggers</h3><p><code>REFRESH MATERIALIZED VIEW</code> reruns the query. Triggers run inside the source transaction. Pgderive reads committed changes asynchronously and updates the results incrementally.</p></article>
          </div>
        </section>
        <EarlyAccess />
      </main>
      <footer className="site">
        <Wordmark />
        <nav aria-label="Footer">
          <a href={demo}>Live demo</a><a href={sqlSupport}>SQL docs</a><a href={repository}>GitHub</a>
          <a href={contactEmail ? 'mailto:' + contactEmail : repository + '/issues'}>Contact</a>
        </nav>
        <span>© 2026 Pgderive</span>
      </footer>
    </>
  )
}

createRoot(document.getElementById('root')).render(<App />)
