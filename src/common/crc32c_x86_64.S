/*
 * RStratix: hand-written x86-64 CRC32C (Castagnoli) kernel, SSE4.2 `crc32q`.
 *
 *   void rstratix_crc32c_x3(uint32_t crc[3], const unsigned char* p, size_t len);
 *
 * Runs three independent crc32q dependency chains over the three adjacent blocks
 * p[0,len), p[len,2len), p[2len,3len). crc[i] holds the running (already inverted,
 * i.e. internal-form) CRC of stream i on entry and receives the updated value on exit.
 * crc32q has 3-cycle latency and 1/cycle throughput, so three chains keep the CRC unit
 * busy every cycle; the caller merges the three results with a GF(2) "shift by len
 * zero bytes" operator (see crc32c.cpp).
 *
 * Preconditions: len > 0 and len % 32 == 0 (callers use 256 and 8192). No alignment
 * requirement. Only call when the CPU supports SSE4.2.
 *
 * System V AMD64 ABI: rdi = crc, rsi = p, rdx = len. Clobbers rax, rcx, rdx, rsi,
 * r8, r9, r10 (all caller-saved). AT&T syntax.
 */
#ifdef __CET__
#include <cet.h>  /* emits .note.gnu.property (IBT/SHSTK) so the link keeps CET */
#endif

    .text
    .globl  rstratix_crc32c_x3
    .type   rstratix_crc32c_x3,@function
    .p2align 5
rstratix_crc32c_x3:
    .cfi_startproc
    endbr64
    movl    (%rdi), %eax            /* chain 0 (zero-extends into rax) */
    movl    4(%rdi), %ecx           /* chain 1 */
    movl    8(%rdi), %r8d           /* chain 2 */
    leaq    (%rsi,%rdx), %rsi       /* end of stream 0 */
    leaq    (%rsi,%rdx), %r9        /* end of stream 1 */
    leaq    (%r9,%rdx), %r10        /* end of stream 2 */
    negq    %rdx                    /* rdx = -len, counts up to 0 */
    .p2align 4
1:
    crc32q  (%rsi,%rdx), %rax
    crc32q  (%r9,%rdx), %rcx
    crc32q  (%r10,%rdx), %r8
    crc32q  8(%rsi,%rdx), %rax
    crc32q  8(%r9,%rdx), %rcx
    crc32q  8(%r10,%rdx), %r8
    crc32q  16(%rsi,%rdx), %rax
    crc32q  16(%r9,%rdx), %rcx
    crc32q  16(%r10,%rdx), %r8
    crc32q  24(%rsi,%rdx), %rax
    crc32q  24(%r9,%rdx), %rcx
    crc32q  24(%r10,%rdx), %r8
    addq    $32, %rdx
    jnz     1b
    movl    %eax, (%rdi)
    movl    %ecx, 4(%rdi)
    movl    %r8d, 8(%rdi)
    ret
    .cfi_endproc
    .size   rstratix_crc32c_x3, .-rstratix_crc32c_x3

    .section .note.GNU-stack,"",@progbits
