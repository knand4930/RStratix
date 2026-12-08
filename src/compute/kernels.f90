! RStratix numerical compute kernels: modern Fortran implementation (rsx_f_*).
!
! Implements the C ABI declared in include/rstratix/compute/kernels.h through ISO_C_BINDING.
! Same algorithms and summation order as the C++ reference kernels (kernels_cpp.cpp), so
! the two engines agree to within a few ulps. Contract (see kernels.h): the caller owns
! every buffer, arrays arrive as (pointer, length) and are never copied, nothing is
! allocated or retained, there is no SAVE / module state (thread safe), NaN samples are
! skipped, undefined results are NaN, error codes only for invalid arguments.
! NULL pointers arrive as absent OPTIONAL dummies (Fortran 2018 C interoperability).
module rsx_kernels
  use, intrinsic :: iso_c_binding, only: c_double, c_int, c_int64_t, c_ptr, c_f_pointer, c_associated
  use, intrinsic :: ieee_arithmetic, only: ieee_is_nan, ieee_value, ieee_quiet_nan, &
                                           ieee_positive_inf, ieee_negative_inf
  implicit none
  private
  public :: rsx_summary, rsx_linreg
  public :: rsx_f_summary, rsx_f_quantiles, rsx_f_ewma, rsx_f_linreg, rsx_f_zscore_count

  integer, parameter :: dp = c_double
  integer, parameter :: i8 = c_int64_t

  integer(c_int), parameter :: RSX_OK = 0
  integer(c_int), parameter :: RSX_ENULL = -1
  integer(c_int), parameter :: RSX_ELENGTH = -2
  integer(c_int), parameter :: RSX_EDOMAIN = -3

  integer(i8), parameter :: BLOCK_LEN = 256_i8   ! summary block (2 KiB, L1 resident)
  integer(i8), parameter :: SELECT_MAX = 8_i8    ! quantiles: more p than this -> full sort
  integer(i8), parameter :: SMALL = 16_i8        ! insertion sort below this length

  ! Mirrors of the C structs (fixed layout).
  type, bind(C) :: rsx_summary
    integer(c_int64_t) :: count
    integer(c_int64_t) :: nan_count
    real(c_double) :: sum
    real(c_double) :: mean
    real(c_double) :: variance
    real(c_double) :: stddev
    real(c_double) :: min
    real(c_double) :: max
  end type rsx_summary

  type, bind(C) :: rsx_linreg
    integer(c_int64_t) :: count
    real(c_double) :: slope
    real(c_double) :: intercept
    real(c_double) :: r2
  end type rsx_linreg

contains

  ! ------------------------------------------------------------------ helpers

  pure elemental real(dp) function lerp7(vlo, vhi, frac)
    real(dp), intent(in) :: vlo, vhi, frac
    if (frac > 0.0_dp) then
      lerp7 = vlo + frac * (vhi - vlo)
    else
      lerp7 = vlo
    end if
  end function lerp7

  pure real(dp) function qnan()
    qnan = ieee_value(1.0_dp, ieee_quiet_nan)
  end function qnan

  pure subroutine swap(a, i, j)
    real(dp), intent(inout), contiguous :: a(:)
    integer(i8), intent(in) :: i, j
    real(dp) :: t
    t = a(i)
    a(i) = a(j)
    a(j) = t
  end subroutine swap

  pure subroutine insertion_sort(a)
    real(dp), intent(inout), contiguous :: a(:)
    integer(i8) :: i, j
    real(dp) :: v
    do i = 2, size(a, kind=i8)
      v = a(i)
      j = i - 1
      do while (j >= 1)
        if (.not. (v < a(j))) exit
        a(j + 1) = a(j)
        j = j - 1
      end do
      a(j + 1) = v
    end do
  end subroutine insertion_sort

  pure subroutine sift_down(a, start, last)
    real(dp), intent(inout), contiguous :: a(:)
    integer(i8), intent(in) :: start, last
    integer(i8) :: root, child
    root = start
    do while (2 * root <= last)
      child = 2 * root
      if (child < last) then
        if (a(child) < a(child + 1)) child = child + 1
      end if
      if (.not. (a(root) < a(child))) return
      call swap(a, root, child)
      root = child
    end do
  end subroutine sift_down

  pure subroutine heapsort(a)
    real(dp), intent(inout), contiguous :: a(:)
    integer(i8) :: n, i
    n = size(a, kind=i8)
    do i = n / 2, 1, -1
      call sift_down(a, i, n)
    end do
    do i = n, 2, -1
      call swap(a, 1_i8, i)
      call sift_down(a, 1_i8, i - 1)
    end do
  end subroutine heapsort

  ! Median-of-three Hoare partition of a(l:r). On return a(l:j) <= pivot <= a(i:r), j < i,
  ! and every element strictly between j and i equals the pivot.
  pure subroutine partition(a, l, r, i, j)
    real(dp), intent(inout), contiguous :: a(:)
    integer(i8), intent(in) :: l, r
    integer(i8), intent(out) :: i, j
    integer(i8) :: mid
    real(dp) :: pv
    mid = l + (r - l) / 2
    if (a(mid) < a(l)) call swap(a, l, mid)
    if (a(r) < a(l)) call swap(a, l, r)
    if (a(r) < a(mid)) call swap(a, mid, r)
    pv = a(mid)
    i = l
    j = r
    do
      do while (a(i) < pv)
        i = i + 1
      end do
      do while (pv < a(j))
        j = j - 1
      end do
      if (i <= j) then
        call swap(a, i, j)
        i = i + 1
        j = j - 1
      end if
      if (i > j) exit
    end do
  end subroutine partition

  pure integer(i8) function depth_budget(n)
    integer(i8), intent(in) :: n
    depth_budget = 2 * (bit_size(n) - leadz(max(n, 1_i8))) + 4
  end function depth_budget

  ! Introselect: reorders a(l:r) so that a(kth) holds the value of that rank, with
  ! a(l:kth-1) <= a(kth) <= a(kth+1:r). Heapsort fallback bounds the worst case.
  pure subroutine select_k(a, l0, r0, kth)
    real(dp), intent(inout), contiguous :: a(:)
    integer(i8), intent(in) :: l0, r0, kth
    integer(i8) :: l, r, i, j, budget
    l = l0
    r = r0
    budget = depth_budget(r - l + 1)
    do while (r - l > SMALL)
      if (budget <= 0) then
        call heapsort(a(l:r))
        return
      end if
      budget = budget - 1
      call partition(a, l, r, i, j)
      if (kth <= j) then
        r = j
      else if (kth >= i) then
        l = i
      else
        return
      end if
    end do
    call insertion_sort(a(l:r))
  end subroutine select_k

  ! Introsort of a(l:r): recurse into the smaller side, loop on the larger.
  pure recursive subroutine sort_range(a, l0, r0, budget0)
    real(dp), intent(inout), contiguous :: a(:)
    integer(i8), intent(in) :: l0, r0, budget0
    integer(i8) :: l, r, i, j, budget
    l = l0
    r = r0
    budget = budget0
    do while (r - l > SMALL)
      if (budget <= 0) then
        call heapsort(a(l:r))
        return
      end if
      budget = budget - 1
      call partition(a, l, r, i, j)
      if (j - l < r - i) then
        call sort_range(a, l, j, budget)
        l = i
      else
        call sort_range(a, i, r, budget)
        r = j
      end if
    end do
    call insertion_sort(a(l:r))
  end subroutine sort_range

  ! ------------------------------------------------------------------ summary

  pure subroutine summary_impl(x, n, res)
    integer(i8), intent(in) :: n
    real(dp), intent(in) :: x(n)
    type(rsx_summary), intent(out) :: res
    real(dp) :: s(4), c(4), lo(4), hi(4), d(4), q(4), dj
    real(dp) :: cnt, mean, m2, total, mn, mx, bc, bs, bm, bd, bq, bm2, nn, delta, pinf, ninf
    integer(i8) :: b, i, j, len, nfull
    pinf = ieee_value(1.0_dp, ieee_positive_inf)
    ninf = ieee_value(1.0_dp, ieee_negative_inf)
    cnt = 0.0_dp
    mean = 0.0_dp
    m2 = 0.0_dp
    total = 0.0_dp
    mn = pinf
    mx = ninf
    do b = 0, n - 1, BLOCK_LEN
      len = min(BLOCK_LEN, n - b)
      nfull = len - mod(len, 4_i8)
      ! pass 1 (4 independent lanes): sum, count, min, max of the non-NaN samples
      s = 0.0_dp
      c = 0.0_dp
      lo = pinf
      hi = ninf
      do i = b + 1, b + nfull, 4
        ! lanes are independent: do concurrent documents (and lets the compiler use) that
        do concurrent (j = 1:4)
          if (.not. ieee_is_nan(x(i + j - 1))) then
            s(j) = s(j) + x(i + j - 1)
            c(j) = c(j) + 1.0_dp
          end if
          if (x(i + j - 1) < lo(j)) lo(j) = x(i + j - 1)
          if (x(i + j - 1) > hi(j)) hi(j) = x(i + j - 1)
        end do
      end do
      do i = b + nfull + 1, b + len
        if (.not. ieee_is_nan(x(i))) then
          s(1) = s(1) + x(i)
          c(1) = c(1) + 1.0_dp
        end if
        if (x(i) < lo(1)) lo(1) = x(i)
        if (x(i) > hi(1)) hi(1) = x(i)
      end do
      bc = (c(1) + c(2)) + (c(3) + c(4))
      if (bc < 0.5_dp) cycle   ! no valid sample in this block (bc is an exact small integer)
      bs = (s(1) + s(2)) + (s(3) + s(4))
      do i = 1, 4
        mn = merge(lo(i), mn, lo(i) < mn)
        mx = merge(hi(i), mx, hi(i) > mx)
      end do
      ! pass 2 over the (cached) block: compensated sum of squared deviations
      bm = bs / bc
      d = 0.0_dp
      q = 0.0_dp
      do i = b + 1, b + nfull, 4
        do concurrent (j = 1:4)
          ! per-iteration temporary in a BLOCK, not a local() locality spec: gfortran
          ! before 15 (Ubuntu 24.04 ships 13) rejects local()
          block
            real(dp) :: dl
            if (.not. ieee_is_nan(x(i + j - 1))) then
              dl = x(i + j - 1) - bm
              d(j) = d(j) + dl
              q(j) = q(j) + dl * dl
            end if
          end block
        end do
      end do
      do i = b + nfull + 1, b + len
        if (.not. ieee_is_nan(x(i))) then
          dj = x(i) - bm
          d(1) = d(1) + dj
          q(1) = q(1) + dj * dj
        end if
      end do
      bd = (d(1) + d(2)) + (d(3) + d(4))
      bq = (q(1) + q(2)) + (q(3) + q(4))
      bm2 = max(0.0_dp, bq - (bd * bd) / bc)
      bm = bm + bd / bc
      ! Chan et al. pairwise merge of (count, mean, M2)
      nn = cnt + bc
      delta = bm - mean
      mean = mean + delta * (bc / nn)
      m2 = m2 + (bm2 + (delta * delta) * ((cnt * bc) / nn))
      cnt = nn
      total = total + bs
    end do
    res%count = int(cnt, i8)
    res%nan_count = n - res%count
    res%sum = total
    if (res%count > 0) then
      res%mean = mean
      res%min = mn
      res%max = mx
    else
      res%mean = qnan()
      res%min = qnan()
      res%max = qnan()
    end if
    if (res%count > 1) then
      res%variance = m2 / (cnt - 1.0_dp)
    else
      res%variance = qnan()
    end if
    res%stddev = sqrt(res%variance)
  end subroutine summary_impl

  integer(c_int) function rsx_f_summary(x, n, out) bind(C, name="rsx_f_summary") result(rc)
    integer(c_int64_t), value :: n
    real(c_double), intent(in), optional :: x(n)
    type(rsx_summary), intent(out), optional :: out
    if (n < 0) then
      rc = RSX_ELENGTH
    else if (.not. present(out) .or. (n > 0 .and. .not. present(x))) then
      rc = RSX_ENULL
    else
      if (n > 0) then
        call summary_impl(x, n, out)
      else
        call summary_empty(out)
      end if
      rc = RSX_OK
    end if
  end function rsx_f_summary

  pure subroutine summary_empty(res)
    type(rsx_summary), intent(out) :: res
    real(dp) :: none(0)
    call summary_impl(none, 0_i8, res)
  end subroutine summary_empty

  ! ------------------------------------------------------------------ quantiles

  pure subroutine quantiles_impl(a, m, p, k, q)
    integer(i8), intent(in) :: m, k
    real(dp), intent(inout), contiguous :: a(:)   ! a(1:m): compacted non-NaN samples
    real(dp), intent(in) :: p(k)
    real(dp), intent(out) :: q(k)
    logical :: done(SELECT_MAX)
    integer(i8) :: r, j, t, lo, start
    real(dp) :: last, h, frac, hi
    last = real(m - 1, dp)
    if (k > SELECT_MAX) then
      call sort_range(a, 1_i8, m, depth_budget(m))
      do concurrent (j = 1:k)
        block   ! per-iteration temporaries (see summary_impl on local())
          real(dp) :: hj, fj
          integer(i8) :: lj
          hj = last * p(j)
          lj = int(floor(hj), i8)
          fj = hj - real(lj, dp)
          if (fj > 0.0_dp) then
            q(j) = lerp7(a(lj + 1), a(lj + 2), fj)
          else
            q(j) = a(lj + 1)
          end if
        end block
      end do
      return
    end if
    ! Selection in ascending p order without allocating: O(k^2) scan for the next p.
    done = .false.
    start = 1
    do r = 1, k
      j = 0
      do t = 1, k
        if (done(t)) cycle
        if (j == 0) then
          j = t
        else if (p(t) < p(j)) then
          j = t
        end if
      end do
      done(j) = .true.
      h = last * p(j)
      lo = int(floor(h), i8)   ! 0-based rank
      frac = h - real(lo, dp)
      call select_k(a, start, m, lo + 1)
      start = lo + 1
      hi = 0.0_dp
      if (frac > 0.0_dp) hi = minval(a(lo + 2:m))
      q(j) = lerp7(a(lo + 1), hi, frac)
    end do
  end subroutine quantiles_impl

  integer(c_int) function rsx_f_quantiles(x, n, scratch, p, k, q) bind(C, name="rsx_f_quantiles") result(rc)
    type(c_ptr), value :: x
    integer(c_int64_t), value :: n
    type(c_ptr), value :: scratch
    integer(c_int64_t), value :: k
    real(c_double), intent(in), optional :: p(k)
    real(c_double), intent(out), optional :: q(k)
    real(c_double), pointer, contiguous :: xs(:), sc(:)
    integer(i8) :: i, m
    rc = RSX_OK
    if (n < 0 .or. k < 0) then
      rc = RSX_ELENGTH
      return
    end if
    if ((n > 0 .and. (.not. c_associated(x) .or. .not. c_associated(scratch))) .or. &
        (k > 0 .and. (.not. present(p) .or. .not. present(q)))) then
      rc = RSX_ENULL
      return
    end if
    if (k == 0) return
    if (any(.not. (p >= 0.0_dp .and. p <= 1.0_dp))) then
      rc = RSX_EDOMAIN
      return
    end if
    m = 0
    if (n > 0) then
      ! scratch may alias x (in place): both views are POINTERs, so aliasing is legal.
      call c_f_pointer(scratch, sc, [n])
      call c_f_pointer(x, xs, [n])
      do i = 1, n
        if (.not. ieee_is_nan(xs(i))) then
          m = m + 1
          sc(m) = xs(i)
        end if
      end do
    end if
    if (m == 0) then
      q = qnan()
      return
    end if
    call quantiles_impl(sc(1:m), m, p, k, q)
  end function rsx_f_quantiles

  ! ------------------------------------------------------------------ ewma

  pure subroutine ewma_impl(x, n, alpha, s)
    integer(i8), intent(in) :: n
    real(dp), intent(in) :: x(n), alpha
    real(dp), intent(out) :: s(n)   ! running average after each sample
    real(dp) :: cur
    logical :: started
    integer(i8) :: i
    cur = qnan()
    started = .false.
    do i = 1, n
      if (.not. ieee_is_nan(x(i))) then
        if (started) then
          cur = alpha * x(i) + (1.0_dp - alpha) * cur
        else
          cur = x(i)
          started = .true.
        end if
      end if
      s(i) = cur
    end do
  end subroutine ewma_impl

  pure real(dp) function ewma_last(x, n, alpha) result(cur)
    integer(i8), intent(in) :: n
    real(dp), intent(in) :: x(n), alpha
    logical :: started
    integer(i8) :: i
    cur = qnan()
    started = .false.
    do i = 1, n
      if (.not. ieee_is_nan(x(i))) then
        if (started) then
          cur = alpha * x(i) + (1.0_dp - alpha) * cur
        else
          cur = x(i)
          started = .true.
        end if
      end if
    end do
  end function ewma_last

  integer(c_int) function rsx_f_ewma(x, n, alpha, out, last) bind(C, name="rsx_f_ewma") result(rc)
    integer(c_int64_t), value :: n
    real(c_double), intent(in), optional :: x(n)
    real(c_double), value :: alpha
    real(c_double), intent(out), optional :: out(n)
    real(c_double), intent(out), optional :: last
    real(dp) :: s
    if (n < 0) then
      rc = RSX_ELENGTH
      return
    end if
    if (n > 0 .and. .not. present(x)) then
      rc = RSX_ENULL
      return
    end if
    if (.not. (alpha > 0.0_dp .and. alpha <= 1.0_dp)) then
      rc = RSX_EDOMAIN
      return
    end if
    rc = RSX_OK
    if (n == 0) then
      if (present(last)) last = qnan()
      return
    end if
    if (present(out)) then
      call ewma_impl(x, n, alpha, out)
      s = out(n)
    else
      s = ewma_last(x, n, alpha)
    end if
    if (present(last)) last = s
  end function rsx_f_ewma

  ! ------------------------------------------------------------------ linear regression

  pure subroutine linreg_impl(t, y, n, has_t, res)
    integer(i8), intent(in) :: n
    real(dp), intent(in) :: t(*), y(n)
    logical, intent(in) :: has_t
    type(rsx_linreg), intent(out) :: res
    real(dp) :: cnt, st, sy, mt, my, a, dt, dy, sdt, sdy, sxx, syy, sxy
    integer(i8) :: i
    cnt = 0.0_dp
    st = 0.0_dp
    sy = 0.0_dp
    do i = 1, n
      if (has_t) then
        a = t(i)
      else
        a = real(i - 1, dp)
      end if
      if (.not. (ieee_is_nan(a) .or. ieee_is_nan(y(i)))) then
        cnt = cnt + 1.0_dp
        st = st + a
        sy = sy + y(i)
      end if
    end do
    res%count = int(cnt, i8)
    res%slope = qnan()
    res%intercept = qnan()
    res%r2 = qnan()
    if (cnt < 2.0_dp) return
    mt = st / cnt
    my = sy / cnt
    sdt = 0.0_dp
    sdy = 0.0_dp
    sxx = 0.0_dp
    syy = 0.0_dp
    sxy = 0.0_dp
    do i = 1, n
      if (has_t) then
        a = t(i)
      else
        a = real(i - 1, dp)
      end if
      if (.not. (ieee_is_nan(a) .or. ieee_is_nan(y(i)))) then
        dt = a - mt
        dy = y(i) - my
        sdt = sdt + dt
        sdy = sdy + dy
        sxx = sxx + dt * dt
        syy = syy + dy * dy
        sxy = sxy + dt * dy
      end if
    end do
    sxx = sxx - (sdt * sdt) / cnt
    syy = syy - (sdy * sdy) / cnt
    sxy = sxy - (sdt * sdy) / cnt
    mt = mt + sdt / cnt
    my = my + sdy / cnt
    if (.not. (sxx > 0.0_dp)) return
    res%slope = sxy / sxx
    res%intercept = my - res%slope * mt
    if (syy > 0.0_dp) then
      res%r2 = min(1.0_dp, max(0.0_dp, (sxy * sxy) / (sxx * syy)))
    else
      res%r2 = 1.0_dp
    end if
  end subroutine linreg_impl

  integer(c_int) function rsx_f_linreg(t, y, n, out) bind(C, name="rsx_f_linreg") result(rc)
    integer(c_int64_t), value :: n
    real(c_double), intent(in), optional :: t(n)
    real(c_double), intent(in), optional :: y(n)
    type(rsx_linreg), intent(out), optional :: out
    real(dp) :: none(1)
    if (n < 0) then
      rc = RSX_ELENGTH
    else if (.not. present(out) .or. (n > 0 .and. .not. present(y))) then
      rc = RSX_ENULL
    else
      rc = RSX_OK
      none = 0.0_dp
      if (n == 0) then
        call linreg_impl(none, none, 0_i8, .false., out)
      else if (present(t)) then
        call linreg_impl(t, y, n, .true., out)
      else
        call linreg_impl(none, y, n, .false., out)
      end if
    end if
  end function rsx_f_linreg

  ! ------------------------------------------------------------------ z-score anomalies

  integer(c_int) function rsx_f_zscore_count(x, n, mean, stddev, k, cnt) &
      bind(C, name="rsx_f_zscore_count") result(rc)
    integer(c_int64_t), value :: n
    real(c_double), intent(in), optional :: x(n)
    real(c_double), value :: mean, stddev, k
    integer(c_int64_t), intent(out), optional :: cnt
    if (n < 0) then
      rc = RSX_ELENGTH
    else if (.not. present(cnt) .or. (n > 0 .and. .not. present(x))) then
      rc = RSX_ENULL
    else if (.not. (k >= 0.0_dp)) then
      rc = RSX_EDOMAIN
    else
      rc = RSX_OK
      if (n == 0) then
        cnt = 0
      else
        cnt = zscore_impl(x, n, mean, k * stddev)
      end if
    end if
  end function rsx_f_zscore_count

  pure integer(i8) function zscore_impl(x, n, mean, thr)
    integer(i8), intent(in) :: n
    real(dp), intent(in) :: x(n), mean, thr
    zscore_impl = count(abs(x - mean) > thr, kind=i8)
  end function zscore_impl

end module rsx_kernels
