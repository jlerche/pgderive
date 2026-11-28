import React from "react";

export function TableLoading({ label, columns }) {
  return <div className="table-wrap" role="status">
    <span className="sr-only">{label}</span>
    <table className="table-loading" aria-hidden="true">
      <tbody>{[0, 1, 2, 3].map((row) => <tr key={row}>
        {Array.from({ length: columns }, (_, column) => <td key={column}><span /></td>)}
      </tr>)}</tbody>
    </table>
  </div>;
}
