import { ChevronLeft, ChevronRight } from 'lucide-react';

interface PaginationBarProps {
  page: number;
  pageSize: number;
  total: number;
  totalPages: number;
  onPageChange: (nextPage: number) => void;
  onPageSizeChange?: (nextSize: number) => void;
  pageSizeOptions?: number[];
  testIdPrefix?: string;
}

export function PaginationBar({
  page,
  pageSize,
  total,
  totalPages,
  onPageChange,
  onPageSizeChange,
  pageSizeOptions = [5, 10, 20, 50],
  testIdPrefix = 'pagination',
}: PaginationBarProps) {
  const safeTotalPages = Math.max(1, totalPages || 1);
  return (
    <div
      data-testid={`${testIdPrefix}-bar`}
      className="flex flex-wrap items-center justify-between gap-2 pt-2 text-xs text-slate-400"
    >
      <div className="flex items-center gap-2">
        <span data-testid={`${testIdPrefix}-summary`}>
          共 <strong className="text-slate-200">{total}</strong> 条 · 第{' '}
          <strong className="text-slate-200">{total === 0 ? 0 : page}</strong> /{' '}
          {total === 0 ? 0 : safeTotalPages} 页
        </span>
        {onPageSizeChange && (
          <select
            aria-label="每页条数"
            data-testid={`${testIdPrefix}-size-select`}
            value={pageSize}
            onChange={(e) => onPageSizeChange(Number(e.target.value))}
            className="rounded bg-slate-950 border border-slate-700 px-1.5 py-0.5 text-[11px] text-slate-200"
          >
            {pageSizeOptions.map((sz) => (
              <option key={sz} value={sz}>
                {sz} 条/页
              </option>
            ))}
          </select>
        )}
      </div>

      <div className="flex items-center gap-1.5">
        <button
          type="button"
          data-testid={`${testIdPrefix}-prev-btn`}
          disabled={page <= 1 || total === 0}
          onClick={() => onPageChange(page - 1)}
          className="inline-flex items-center gap-1 px-2 py-1 rounded bg-slate-800 hover:bg-slate-700 disabled:opacity-40 disabled:cursor-not-allowed text-slate-200 cursor-pointer"
        >
          <ChevronLeft className="h-3.5 w-3.5" />
          上一页
        </button>
        <button
          type="button"
          data-testid={`${testIdPrefix}-next-btn`}
          disabled={page >= safeTotalPages || total === 0}
          onClick={() => onPageChange(page + 1)}
          className="inline-flex items-center gap-1 px-2 py-1 rounded bg-slate-800 hover:bg-slate-700 disabled:opacity-40 disabled:cursor-not-allowed text-slate-200 cursor-pointer"
        >
          下一页
          <ChevronRight className="h-3.5 w-3.5" />
        </button>
      </div>
    </div>
  );
}
