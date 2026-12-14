import { Fragment, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { ArrowRight, ArrowUpRight, Check, CheckCircle2, ArrowDownToLine, Cpu, Database, FileCode, Layers, Mail, RotateCcw, Table2, Terminal } from 'lucide-react'
import '@fontsource-variable/geist'
import '@fontsource-variable/geist-mono'
import './style.css'

const demo = 'https://demo.pgderive.com/'
const contactEmail = import.meta.env.VITE_CONTACT_EMAIL
const workflow = [
  { icon: Database, title: 'Source tables', subtitle: 'orders, customers', step: '1 · Read', text: 'Capture source changes from PostgreSQL logical replication in transaction order.' },
  { icon: Cpu, title: 'Pgderive engine', subtitle: 'retained query state', step: '2 · Compute', text: 'Apply each transaction to retained query state and compute the affected result rows.', emphasized: true },
  { icon: Table2, title: 'Result table', subtitle: 'pgderive_query_8.results', step: '3 · Publish', text: 'Write result changes and durable progress together in PostgreSQL.' },
]
const guarantees = [
  [Layers, 'Transaction boundaries', 'Results reflect complete source transactions in commit order. A reader sees the old result or the new one, never half of a change.'],
  [ArrowDownToLine, 'Durable progress', 'Pgderive commits result updates and their source position together before acknowledging progress to PostgreSQL.'],
  [RotateCcw, 'Restart recovery', 'During an outage, the last published table stays readable. Recovery replays retained WAL. Losing the slot requires a rebuild.'],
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
    <figure className="frame example" aria-label="Example: a new order updates one row of a revenue result">
      <figcaption className="frame-bar"><span className="file"><FileCode aria-hidden="true" />revenue_by_customer.sql</span><span>PostgreSQL</span></figcaption>
      <pre><code><b>SELECT</b> customer_id,{'\n       '}<b>SUM</b>(amount_cents) <b>AS</b> revenue_cents{'\n'}<b>FROM</b>   orders{'\n'}<b>GROUP BY</b> customer_id;</code></pre>
      <p className="event"><strong className="tag">INSERT</strong>orders · customer 1042 · $25.00 · committed</p>
      <div className="result-head">Result table</div>
      <div className="table-scroll">
        <table aria-label="Revenue by customer before and after the order, in cents">
          <thead><tr><th scope="col">customer_id</th><th scope="col">before</th><th scope="col">revenue_cents</th></tr></thead>
          <tbody>
            <tr className="changed"><th scope="row">1042</th><td>18,400</td><td>20,900 <span className="delta">+2,500</span></td></tr>
            <tr><th scope="row">1089</th><td>9,600</td><td>9,600</td></tr>
            <tr><th scope="row">1107</th><td>7,250</td><td>7,250</td></tr>
          </tbody>
        </table>
      </div>
    </figure>
  )
}

function Workflow() {
  return (
    <figure className="frame diagram" aria-label="Pipeline from PostgreSQL WAL to the result table">
      <div className="flow">
        {workflow.map(({ icon: Icon, title, subtitle, step, text, emphasized }, index) => (
          <Fragment key={title}>
            {index > 0 && <div className="wire" aria-hidden="true"><span /></div>}
            <div className="stage">
              <div className={emphasized ? 'node engine' : 'node'}>
                <strong><Icon aria-hidden="true" />{title}</strong><span className="sub">{subtitle}</span>
              </div>
              <span className="step">{step}</span>
              <p>{text}</p>
            </div>
          </Fragment>
        ))}
      </div>
      <figcaption className="diagram-foot"><span>Joins and aggregates supported</span><span>Query state kept in S3-compatible storage</span></figcaption>
    </figure>
  )
}

function PsqlSession() {
  return (
    <figure className="frame" aria-label="Example psql session">
      <figcaption className="frame-bar">
        <span className="file"><Terminal aria-hidden="true" />psql</span>
        <span className="dots" aria-hidden="true"><i /><i /><i /></span>
      </figcaption>
      <pre tabIndex={0} aria-label="SQL query and result"><code><span className="prompt">app=&gt; </span><b>SELECT</b> customer_id, revenue_cents{'\n'}<span className="prompt">{'  ->  '}</span><b>FROM</b> pgderive_query_8.results{'\n'}<span className="prompt">{'  ->  '}</span><b>ORDER BY</b> revenue_cents <b>DESC LIMIT</b>{' 3;\n\n customer_id | revenue_cents\n-------------+---------------\n        1042 |         20900\n        1089 |          9600\n        1107 |          7250\n(3 rows)'}</code></pre>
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
    <section id="early-access" className="early-access" aria-labelledby="early-access-title">
      <div className="site">
        <h2 id="early-access-title">Get early access.</h2>
        <p className="lead">Join the list for launch updates and early access invitations.</p>
        <form onSubmit={subscribe}>
          <label className="sr-only" htmlFor="signup-email">Email address</label>
          <div className="signup-fields">
            <span className="email-field"><Mail aria-hidden="true" /><input id="signup-email" name="email" type="email" autoComplete="email" placeholder="you@company.com" aria-describedby="signup-privacy" maxLength={254} required /></span>
            <button className="button" type="submit" disabled={status === 'Submitting…'}>Join the waitlist</button>
          </div>
          <p id="signup-privacy">Only launch updates and invitations. No spam.</p>
          <p className={success ? "signup-success" : undefined} role="status">{success && <CheckCircle2 aria-hidden="true" />}{status}</p>
        </form>
      </div>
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
            <a className="nav-link" href="#how-it-works">How it works</a>
            <a className="nav-link" href="#requirements">Requirements</a>
            <a className="outline" href={demo}>Live demo <ArrowUpRight aria-hidden="true" /></a>
          </nav>
        </div>
      </header>
      <main>
        <section className="hero" aria-labelledby="headline">
          <div className="site split">
            <div>
              <h1 id="headline">Stop refreshing expensive materialized views.</h1>
              <p className="lead">Pgderive maintains a PostgreSQL table from your SQL query as source data changes. Read it from your app with ordinary SQL.</p>
              <div className="actions">
                <a className="button large" href="#early-access">Get early access <ArrowRight aria-hidden="true" /></a>
                <a className="outline large" href={demo}>Live demo <ArrowUpRight aria-hidden="true" /></a>
              </div>
              <ul className="meta">
                {['Standard logical replication', 'Results in your database', 'Read with ordinary SQL'].map(label => <li key={label}><Check aria-hidden="true" />{label}</li>)}
              </ul>
            </div>
            <Example />
          </div>
        </section>
        <section id="how-it-works" aria-labelledby="workflow-title">
          <div className="site">
            <div className="intro">
              <h2 id="workflow-title">Only the results a commit affects are updated.</h2>
              <p className="lead">Pgderive follows each committed transaction from the WAL to your result table and updates the affected results.</p>
            </div>
            <Workflow />
          </div>
        </section>
        <section aria-labelledby="guarantees-title">
          <div className="site">
            <div className="intro">
              <h2 id="guarantees-title">Whole transactions, published together.</h2>
              <p className="lead">Updates are asynchronous. One publication can combine several commits, so intermediate states may never appear.</p>
            </div>
            <div className="columns">
              {guarantees.map(([Icon, title, text]) => (
                <article className="feature" key={title}><Icon aria-hidden="true" /><h3>{title}</h3><p>{text}</p></article>
              ))}
            </div>
          </div>
        </section>
        <section aria-labelledby="read-results-title">
          <div className="site split">
            <div>
              <h2 id="read-results-title">Read results like any other table.</h2>
              <p className="lead">Results land in an ordinary PostgreSQL table. Query it from your app, join it, index it, or point a BI tool at it. No new client or protocol.</p>
            </div>
            <PsqlSession />
          </div>
        </section>
        <section id="requirements" aria-labelledby="requirements-title">
          <div className="site reqs">
            <div>
              <h2 id="requirements-title">Runs beside your PostgreSQL.</h2>
              <ul className="checklist">
                <li><Check aria-hidden="true" /><code>wal_level=logical</code></li>
                <li><Check aria-hidden="true" />Replication, source read and destination schema privileges</li>
                <li><Check aria-hidden="true" /><span>A publication with <code>REPLICA IDENTITY FULL</code> on its source tables</span></li>
                <li><Check aria-hidden="true" />One slot per query, spare slots for rebuilds and a WAL retention limit</li>
              </ul>
            </div>
            <div className="requirements-notes">
              <article id="sql">
                <h3>Supported SQL</h3>
                <p>Start with filters, equality joins and grouped totals. Pgderive checks your query against the source publication before creating a slot.</p>
                <details>
                  <summary>SQL compatibility and limits</summary>
                  <p>Use a single SELECT with unique output names and schema-qualified tables. COUNT, SUM, AVG, DISTINCT, outer joins, windows and subqueries work in selected combinations.</p>
                  <p>Types and collations matter. For example, you can project a double precision value but cannot use it as a join key. Recursive queries and regular expressions are unsupported.</p>
                  <p>Every result is an ordinary table. Apply ORDER BY when reading it if order matters.</p>
                </details>
              </article>
              <article><h3>Compared with materialized views</h3><p><code>REFRESH MATERIALIZED VIEW</code> reruns the whole query. Pgderive reads committed changes and updates the affected rows.</p></article>
              <article><h3>Compared with triggers</h3><p>Triggers execute within the transaction that fires them. Pgderive processes committed changes asynchronously from the WAL.</p></article>
            </div>
          </div>
        </section>
        <EarlyAccess />
      </main>
      <footer>
        <div className="site footer-content">
        <Wordmark />
        <nav aria-label="Footer">
          <a href={demo}>Live demo</a>
          {contactEmail && <a href={'mailto:' + contactEmail}>Contact</a>}
        </nav>
        <span>© 2026 Pgderive</span>
        </div>
      </footer>
    </>
  )
}

createRoot(document.getElementById('root')).render(<App />)
