/*
 * Copyright (c) 2026, s0up and the autobrr contributors.
 * SPDX-License-Identifier: GPL-2.0-or-later
 */

import type { ReactNode } from "react"

import { Field } from "@/components/kit/Field"
import { Input } from "@/components/ui/input"

interface StreamCountFieldProps {
  label: string
  help: string
  max: number
  value: number | undefined
  error?: ReactNode
  onBlur: () => void
  onChange: (value: number | undefined) => void
}

export function StreamCountField({ label, help, max, value, error, onBlur, onChange }: StreamCountFieldProps) {
  return (
    <Field label={label} help={help} error={error}>
      <Input
        type="number"
        min={1}
        max={max}
        step={1}
        inputMode="numeric"
        value={value ?? ""}
        onBlur={onBlur}
        onChange={(event) => onChange(event.target.value === "" ? undefined : event.target.valueAsNumber)}
        className="w-24"
      />
    </Field>
  )
}
