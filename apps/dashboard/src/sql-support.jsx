import React from "react";
import { Link, useParams } from "react-router-dom";
import Markdown from "react-markdown";
import remarkGfm from "remark-gfm";
import rehypeSlug from "rehype-slug";
import documents from "./generated/sql-contracts.json";

export default function SqlSupport() {
  const { document = "postgres-capabilities" } = useParams();
  const content = Object.hasOwn(documents, document) ? documents[document] : null;
  return <main className="support-contract"><Link className="wordmark" to="/">pgderive<span>.</span></Link><p><Link to="/support/sql">SQL support</Link></p>
    {content ? <Markdown remarkPlugins={[remarkGfm]} rehypePlugins={[rehypeSlug]} components={{
      a({ href, children }) {
        if (href?.startsWith("#")) return <a href={href}>{children}</a>;
        const match = href?.match(/^(?:\.\/)?([a-z0-9-]+)\.md(#[a-z0-9-]+)?$/);
        if (match && Object.hasOwn(documents, match[1])) return <a href={`/support/sql/${match[1]}${match[2] || ""}`}>{children}</a>;
        return <span>{children}</span>;
      },
      table({ children }) { return <div className="table-wrap"><table>{children}</table></div>; },
    }}>{content}</Markdown> : <><h1>Support document unavailable</h1><Link to="/support/sql">Open SQL support</Link></>}
  </main>;
}
