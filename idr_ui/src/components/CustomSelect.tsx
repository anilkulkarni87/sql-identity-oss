import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react'
import type { CSSProperties } from 'react'
import { createPortal } from 'react-dom'
import { Check, ChevronDown } from 'lucide-react'

export interface SelectOption {
    value: string
    label: string
}

interface CustomSelectProps {
    value: string
    onChange: (value: string) => void
    options: SelectOption[]
    className?: string
    buttonClassName?: string
    menuClassName?: string
    placeholder?: string
    ariaLabel?: string
}

export function CustomSelect({
    value,
    onChange,
    options,
    className = '',
    buttonClassName = '',
    menuClassName = '',
    placeholder = 'Select…',
    ariaLabel,
}: CustomSelectProps) {
    const [open, setOpen] = useState(false)
    const [menuStyle, setMenuStyle] = useState<CSSProperties | null>(null)
    const containerRef = useRef<HTMLDivElement>(null)
    const buttonRef = useRef<HTMLButtonElement>(null)
    const menuRef = useRef<HTMLDivElement>(null)

    const selected = options.find((o) => o.value === value)

    const menuTokens = menuClassName.split(/\s+/).filter(Boolean)
    const alignRight = menuTokens.includes('right-0') && !menuTokens.includes('left-0')
    const matchButtonWidth = menuTokens.includes('w-full')
    const filteredMenuClassName = menuTokens
        .filter((t) => !['absolute', 'left-0', 'right-0', 'right-auto', 'w-full', 'w-max'].includes(t) && !/^max-h-/.test(t))
        .join(' ')

    const updatePosition = useCallback(() => {
        const btn = buttonRef.current
        if (!btn) return
        const rect = btn.getBoundingClientRect()
        const spaceBelow = window.innerHeight - rect.bottom - 12
        const spaceAbove = rect.top - 12
        const openUp = !(spaceBelow >= 220 || spaceBelow >= spaceAbove)
        const maxHeight = Math.min(360, Math.max(160, openUp ? spaceAbove : spaceBelow))
        const minWidth = Math.max(rect.width, 240)
        const maxWidth = Math.min(window.innerWidth - 16, Math.max(rect.width, 420))

        const nextStyle: CSSProperties = {
            position: 'fixed',
            zIndex: 9999,
            maxHeight,
            ...(openUp ? { bottom: window.innerHeight - rect.top + 4 } : { top: rect.bottom + 4 }),
            ...(matchButtonWidth
                ? { width: rect.width, maxWidth: window.innerWidth - 16 }
                : { minWidth, maxWidth }),
            ...(alignRight
                ? { right: Math.max(8, window.innerWidth - rect.right) }
                : {
                      left: Math.max(
                          8,
                          Math.min(rect.left, window.innerWidth - (matchButtonWidth ? rect.width : minWidth) - 8)
                      ),
                  }),
        }
        setMenuStyle(nextStyle)
    }, [alignRight, matchButtonWidth])

    useLayoutEffect(() => {
        if (!open) return
        updatePosition()
        const handleScroll = (e: Event) => {
            if (menuRef.current && e.target instanceof Node && menuRef.current.contains(e.target)) {
                return
            }
            updatePosition()
        }
        window.addEventListener('resize', updatePosition)
        window.addEventListener('scroll', handleScroll, true)
        return () => {
            window.removeEventListener('resize', updatePosition)
            window.removeEventListener('scroll', handleScroll, true)
        }
    }, [open, updatePosition])

    useEffect(() => {
        if (!open) return
        const handleOutside = (e: MouseEvent) => {
            const target = e.target as Node
            if (
                containerRef.current &&
                !containerRef.current.contains(target) &&
                (!menuRef.current || !menuRef.current.contains(target))
            ) {
                setOpen(false)
            }
        }
        const handleKey = (e: KeyboardEvent) => {
            if (e.key === 'Escape') setOpen(false)
        }
        document.addEventListener('mousedown', handleOutside)
        document.addEventListener('keydown', handleKey)
        return () => {
            document.removeEventListener('mousedown', handleOutside)
            document.removeEventListener('keydown', handleKey)
        }
    }, [open])

    return (
        <div ref={containerRef} className={`relative inline-block ${className}`}>
            <button
                ref={buttonRef}
                type="button"
                onClick={(e) => {
                    e.stopPropagation()
                    setOpen((prev) => !prev)
                }}
                aria-expanded={open}
                aria-label={ariaLabel}
                className={`w-full flex items-center justify-between gap-2 bg-surface hover:bg-subtle border ${
                    open ? 'border-accent ring-1 ring-accent' : 'border-line-strong'
                } rounded-md px-2.5 py-1.5 text-left text-xs text-ink transition-colors focus:outline-none focus-visible:ring-2 focus-visible:ring-accent ${buttonClassName}`}
            >
                <span className="truncate">{selected ? selected.label : placeholder}</span>
                <ChevronDown
                    className={`w-3.5 h-3.5 shrink-0 text-ink-muted transition-transform duration-150 ${
                        open ? 'rotate-180 text-accent' : ''
                    }`}
                />
            </button>

            {open &&
                createPortal(
                    <div
                        ref={menuRef}
                        style={menuStyle ?? { position: 'fixed', zIndex: 9999 }}
                        onClick={(e) => e.stopPropagation()}
                        className={`overflow-y-auto rounded-md bg-surface border border-line-strong shadow-popover p-1 ${filteredMenuClassName}`}
                    >
                        {options.map((opt) => {
                            const isSelected = opt.value === value
                            return (
                                <button
                                    key={opt.value}
                                    type="button"
                                    onClick={() => {
                                        onChange(opt.value)
                                        setOpen(false)
                                    }}
                                    className={`w-full flex items-center justify-between gap-3 px-2.5 py-1.5 rounded text-left text-xs transition-colors ${
                                        isSelected
                                            ? 'bg-selected text-accent font-medium'
                                            : 'text-ink-secondary hover:bg-subtle hover:text-ink'
                                    }`}
                                >
                                    <span className="truncate">{opt.label}</span>
                                    {isSelected && <Check className="w-3.5 h-3.5 shrink-0 text-accent" />}
                                </button>
                            )
                        })}
                    </div>,
                    document.body
                )}
        </div>
    )
}
