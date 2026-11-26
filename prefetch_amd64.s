//go:build amd64

#include "textflag.h"

// func prefetchT0(addr unsafe.Pointer)
// Hints the CPU to bring the cache line containing *addr into L1.
TEXT ·prefetchT0(SB), NOSPLIT, $0-8
    MOVQ addr+0(FP), AX
    PREFETCHT0 (AX)
    RET

TEXT ·prefetchGroupSlots(SB), NOSPLIT, $0-8
    MOVQ group+0(FP), AX
    MOVQ 8(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 16(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 24(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 32(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 40(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 48(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 56(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    RET

TEXT ·prefetchSpan(SB), NOSPLIT, $0-16
    MOVQ addr+0(FP), AX
    MOVQ size+8(FP), CX
    LEAQ -1(AX)(CX*1), CX
    ANDQ $-64, AX
span:
    PREFETCHT0 (AX)
    ADDQ $64, AX
    CMPQ AX, CX
    JLS span
    RET

TEXT ·prefetchSlotEntries(SB), NOSPLIT, $0-16
    MOVQ block+0(FP), AX
    MOVQ lastByte+8(FP), DX
    MOVQ 0(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    PREFETCHT0 (CX)(DX*1)
    MOVQ 8(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    PREFETCHT0 (CX)(DX*1)
    MOVQ 16(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    PREFETCHT0 (CX)(DX*1)
    MOVQ 24(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    PREFETCHT0 (CX)(DX*1)
    MOVQ 32(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    PREFETCHT0 (CX)(DX*1)
    MOVQ 40(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    PREFETCHT0 (CX)(DX*1)
    MOVQ 48(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    PREFETCHT0 (CX)(DX*1)
    MOVQ 56(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    PREFETCHT0 (CX)(DX*1)
    RET

TEXT ·prefetchGroupRun(SB), NOSPLIT, $0-16
    MOVQ group+0(FP), AX
    MOVQ groups+8(FP), DX
    TESTQ DX, DX
    JEQ done
run:
    MOVQ 8(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 16(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 24(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 32(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 40(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 48(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    MOVQ 56(AX), CX
    TESTQ CX, CX
    CMOVQEQ AX, CX
    PREFETCHT0 (CX)
    ADDQ $64, AX
    DECQ DX
    JNE run
done:
    RET
