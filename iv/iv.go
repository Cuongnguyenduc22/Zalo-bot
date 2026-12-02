package iv

import (
	"math"
)

// --- Shared Constants & Primitives (from common.go & logb_hh.go) ---

const (
	dblEpsilon    = 2.2204460492503131e-16
	dblMax        = math.MaxFloat64
	threshold     = 0.46875
	xneg          = -26.6287357137514
	xbig          = 26.543
	sqrttwo       = 1.41421356237309504880
	sqrtPiOverTwo = 1.25331413731550025120
	invSqrtPi     = 0.5641895835477563
	invSqrt2Pi    = 0.39894228040143267793994605993438
	invSqrt2      = 0.70710678118654752440

	ca0, ca1, ca2, ca3, ca4 = 3.1611237438705656, 113.864154151050156, 377.485237685302021, 3209.37758913846947, 0.185777706184603153
	cb0, cb1, cb2, cb3      = 23.6012909523441209, 244.024637934444173, 1282.61652607737228, 2844.23683343917062
	cc0, cc1, cc2, cc3, cc4 = 0.564188496988670089, 8.88314979438837594, 66.1191906371416295, 298.635138197400131, 881.95222124176909
	cc5, cc6, cc7, cc8      = 1712.04761263407058, 2051.07837782607147, 1230.33935479799725, 2.15311535474403846e-8
	cd0, cd1, cd2, cd3, cd4 = 15.7449261107098347, 117.693950891312499, 537.181101862009858, 1621.38957456669019, 3290.79923573345963
	cd5, cd6, cd7           = 4362.61909014324716, 3439.36767414372164, 1230.33935480374942
	cp0, cp1, cp2, cp3, cp4, cp5 = 0.305326634961232344, 0.360344899949804439, 0.125781726111229246, 0.0160837851487422766, 6.58749161529837803e-4, 0.0163153871373020978
	cq0, cq1, cq2, cq3, cq4      = 2.56852019228982242, 1.87295284992346047, 0.527905102951428412, 0.0605183413124413191, 0.00233520497626869185

	sCeil        = 5.0
	resTol       = 1e-12
	fastStepTol  = 1e-6
	fastResGuard = 1e-3

	asP           = 0.2316419
	asB1          = 0.319381530
	asB2          = -0.356563782
	asB3          = 1.781477937
	asB4          = -1.821255978
	asB5          = 1.330274429
	tailThreshold = 3.5
)

func ErfcxCody_Baseline(x float64) float64 {
	y := x
	if y < 0 {
		y = -y
	}
	if y <= threshold {
		z := y * y
		num := ((((ca4*z + ca0)*z + ca1)*z + ca2)*z + ca3)
		den := ((((z + cb0)*z + cb1)*z + cb2)*z + cb3)
		return math.Exp(z) * (1.0 - x*(num/den))
	}
	if x < xneg {
		return dblMax
	}
	if y <= 4.0 {
		num := ((((((((cc8*y + cc0)*y + cc1)*y + cc2)*y + cc3)*y + cc4)*y + cc5)*y + cc6)*y + cc7)
		den := ((((((((y + cd0)*y + cd1)*y + cd2)*y + cd3)*y + cd4)*y + cd5)*y + cd6)*y + cd7)
		res := num / den
		if x < 0 {
			return 2.0*math.Exp(x*x) - res
		}
		return res
	}
	z := 1.0 / (y * y)
	num := (((((cp5*z + cp0)*z + cp1)*z + cp2)*z + cp3)*z + cp4)
	den := (((((z + cq0)*z + cq1)*z + cq2)*z + cq3)*z + cq4)
	res := (invSqrtPi - z*(num/den)) / y
	if x < 0 {
		return 2.0*math.Exp(x*x) - res
	}
	return res
}

func ErfinvFast_High(x float64) float64 {
	if x < -1 || x > 1 {
		return math.NaN()
	}
	if x == 0 {
		return 0
	}
	l := math.Log(1 - x*x)
	part := 4.330746750799873 + l*0.5
	return math.Copysign(math.Sqrt(math.Sqrt(part*part-l*6.802721088435374)-part), x)
}

// HybridNorm returns both the standard normal PDF N'(x) and CDF N(x).
func HybridNorm(x float64) (pdf, cdf float64) {
	pdf = invSqrt2Pi * math.Exp(-0.5*x*x)
	absX := math.Abs(x)
	if absX > tailThreshold {
		cdf = 0.5 * math.Erfc(-x*invSqrt2)
		return pdf, cdf
	}
	t := 1.0 / (1.0 + asP*absX)
	poly := t * (asB1 + t*(asB2+t*(asB3+t*(asB4+t*asB5))))
	cdfApprox := 1.0 - pdf*poly
	if x < 0 {
		return pdf, 1.0 - cdfApprox
	}
	return pdf, cdfApprox
}

func NormalPDF(x float64) float64 {
	pdf, _ := HybridNorm(x)
	return pdf
}

func fastExp7(x float64) float64 {
	return math.Exp(x)
}

func fastLogMapped(x float64) float64 {
	return math.Log(x)
}

// --- SQB Implied Volatility Solver (from sqb.go) ---

func impliedVolSQB(beta, thetaX float64, maxIter int, initialGuessS float64) float64 {
	if thetaX > 0 {
		thetaX = 0
	}
	if beta <= 0 {
		return 0
	}

	bMax := math.Exp(0.5 * thetaX)
	if beta >= bMax {
		return sCeil
	}
	bMinInv := 1.0 / bMax

	var s float64
	if initialGuessS > 0 {
		s = initialGuessS
	} else if thetaX == 0 {
		s = 2.828427124746190 * ErfinvFast_High(beta)
	} else {
		sqrtAx := math.Sqrt(-thetaX)
		ome := 1.0 - ErfcxCody_Baseline(sqrtAx)
		sc := sqrttwo * sqrtAx
		bc := 0.5 * bMax * ome
		invSc := 1.0 / sc
		y := (beta - bc) / (bMax * invSqrt2Pi)
		y2 := y * y
		s = sc + y*(1.0+y2*((1.0/6.0)+y*(-0.125*invSc+y*((7.0/120.0)+0.125*invSc*invSc))))
		if s <= 0 || s >= sCeil {
			s = sc + y*(1.0+y2*(1.0/6.0))
			if s <= 0 || s >= sCeil {
				if beta < bc {
					s = sc - sqrtPiOverTwo*ome
					if s <= 0 {
						s = dblEpsilon
					}
				} else {
					s = sc + sqrtPiOverTwo*(2.0-ome)
				}
			}
		}
	}

	sLo, sHi := 0.0, sCeil
	if math.IsNaN(s) || s <= sLo || s >= sHi {
		s = 0.5 * (sLo + sHi)
	}

	lnBeta := math.Log(beta)
	const doubleInvSqrt2Pi = 2.0 * invSqrt2Pi

	for i := 0; i < maxIter; i++ {
		h := thetaX / s
		t := 0.5 * s
		lnXi := -0.5 * (h*h + t*t)
		expLnXi := math.Exp(lnXi)
		q1 := -invSqrt2 * (h + t)
		q2 := -invSqrt2 * (h - t)

		var b, bpob float64
		absQ1 := math.Abs(q1)
		absQ2 := math.Abs(q2)

		if absQ1 < threshold {
			z1 := q1 * q1
			num1 := ((((ca4*z1 + ca0)*z1 + ca1)*z1 + ca2)*z1 + ca3)
			den1 := ((((z1 + cb0)*z1 + cb1)*z1 + cb2)*z1 + cb3)
			erfc1 := 1.0 - q1*(num1/den1)
			if absQ2 < threshold {
				z2 := q2 * q2
				num2 := ((((ca4*z2 + ca0)*z2 + ca1)*z2 + ca2)*z2 + ca3)
				den2 := ((((z2 + cb0)*z2 + cb1)*z2 + cb2)*z2 + cb3)
				erfc2 := 1.0 - q2*(num2/den2)
				b = 0.5 * (bMax*erfc1 - bMinInv*erfc2)
			} else {
				b = 0.5 * (bMax*erfc1 - expLnXi*ErfcxCody_Baseline(q2))
			}
		} else {
			b = 0.5 * expLnXi * (ErfcxCody_Baseline(q1) - ErfcxCody_Baseline(q2))
		}

		bx := b
		if bx < 0 {
			bx = 0
		}
		if bx >= bMax {
			bx = bMax - dblEpsilon
		}

		f := math.Log(bx) - lnBeta
		if math.IsNaN(f) {
			s = 0.5 * (sLo + sHi)
			continue
		}

		if b > 0 {
			bpob = (invSqrt2Pi * expLnXi) / bx
		} else {
			bpob = doubleInvSqrt2Pi / (math.Erfc(q1) - math.Erfc(q2))
		}

		if math.Abs(f) < resTol {
			break
		}

		if f > 0 {
			sHi = s
		} else {
			sLo = s
		}

		x2OverS3 := h * h / s
		h2 := x2OverS3 - s*0.25
		h3 := h2*h2 - 3.0*(x2OverS3/s) - 0.25
		h4 := h3*h2 - 6.0*h2*(x2OverS3/s) + 6.0*(x2OverS3/(s*s))

		bPrimeOverB := bpob
		b2PrimeOverB := bPrimeOverB * (h2 + bPrimeOverB)
		b3PrimeOverB := bPrimeOverB * (h3 + 3.0*h2*bPrimeOverB + bPrimeOverB*bPrimeOverB)
		b4PrimeOverB := bPrimeOverB * (h4 + 4.0*h3*bPrimeOverB + 3.0*h2*h2*bPrimeOverB + 6.0*h2*bPrimeOverB*bPrimeOverB + bPrimeOverB*bPrimeOverB*bPrimeOverB)

		a1 := bPrimeOverB
		a2 := 0.5 * (b2PrimeOverB - a1*a1)
		a3 := (1.0 / 6.0) * (b3PrimeOverB - 3.0*a2*a1 - a1*a1*a1)
		a4 := (1.0 / 24.0) * (b4PrimeOverB - 4.0*a3*a1 - 3.0*a2*a2 - 6.0*a2*a1*a1 - a1*a1*a1*a1)

		invA1 := 1.0 / a1
		invA1_2 := invA1 * invA1
		invA1_3 := invA1_2 * invA1
		invA1_4 := invA1_3 * invA1

		var ds float64
		if math.Abs(f) < fastResGuard {
			ds = -f * invA1 * (1.0 - a2*f*invA1_2 + (2.0*a2*a2-a1*a3)*f*f*invA1_4)
		} else {
			h1_step := -f / (a1 + 0.5*a2*-f)
			ds = h1_step * (1.0 + 0.5*a2*h1_step + (1.0/6.0)*a3*h1_step*h1_step) / (1.0 + a2*h1_step + 0.5*a3*h1_step*h1_step + (1.0/24.0)*a4*h1_step*h1_step*h1_step)
		}

		sNext := s + ds
		if sNext > sLo && sNext < sHi {
			if math.Abs(ds) < fastStepTol*s {
				s = sNext
				break
			}
			s = sNext
		} else {
			s = 0.5 * (sLo + sHi)
		}
	}
	return s
}

// --- SQB-1H Single-Step Fast Path Solver (from sqb1h.go) ---

const (
	sqb1hLo         = 0.05
	sqb1hHi         = 40.0
	sqb1hMaxRelStep = 0.035
)

func CalculateIVSQB1H(marketPrice, S, K, T, r, ratio, initialGuess float64) float64 {
	if math.IsNaN(marketPrice) || math.IsInf(marketPrice, 0) || marketPrice <= 0 ||
		T <= 0 || S <= 0 || K <= 0 || ratio <= 0 {
		return 0
	}

	price := marketPrice * ratio
	er := fastExp7(0.5 * r * T)
	q := math.Sqrt(S / K)
	bMaxRaw := q * er
	thetaX := fastLogMapped(S/K) + r*T
	beta := price * er / (q * K)

	var bMax float64
	if thetaX > 0 {
		beta -= bMaxRaw - 1.0/bMaxRaw
		thetaX = -thetaX
		bMax = 1.0 / bMaxRaw
	} else {
		bMax = bMaxRaw
	}

	sqrtT := math.Sqrt(T)
	var s0 float64
	if initialGuess > 0 {
		s0 = initialGuess * sqrtT
	}

	s, ok := impliedVolSQB1Halley(beta, thetaX, bMax, s0)
	if !ok {
		s = impliedVolSQB(beta, thetaX, 16, s0)
	}

	sigma := s / sqrtT
	if math.IsNaN(sigma) || math.IsInf(sigma, 0) || sigma < 0 {
		return 0
	}
	return sigma
}

func impliedVolSQB1Halley(beta, thetaX, bMax, initialGuessS float64) (float64, bool) {
	if thetaX > 0 {
		thetaX = 0
	}
	if beta <= 0 || beta >= bMax {
		return 0, false
	}
	bMinInv := 1.0 / bMax

	var s float64
	if initialGuessS > 0 {
		s = initialGuessS
	} else if thetaX == 0 {
		s = 2.828427124746190 * ErfinvFast_High(beta)
	} else {
		sqrtAx := math.Sqrt(-thetaX)
		ome := 1.0 - ErfcxCody_Baseline(sqrtAx)
		sc := sqrttwo * sqrtAx
		bc := 0.5 * bMax * ome
		invSc := 1.0 / sc
		y := (beta - bc) / (bMax * invSqrt2Pi)
		y2 := y * y
		s = sc + y*(1.0+y2*((1.0/6.0)+y*(-0.125*invSc+y*((7.0/120.0)+0.125*invSc*invSc))))
		if s <= 0 || s >= sqb1hHi {
			s = sc + y*(1.0+y2*(1.0/6.0))
			if s <= 0 || s >= sqb1hHi {
				if beta < bc {
					s = sc - sqrtPiOverTwo*ome
					if s <= 0 {
						s = dblEpsilon
					}
				} else {
					s = sc + sqrtPiOverTwo*(2.0-ome)
				}
			}
		}
	}

	if math.IsNaN(s) || s <= sqb1hLo || s >= sqb1hHi {
		return 0, false
	}

	h := thetaX / s
	t := 0.5 * s
	lnXi := -0.5 * (h*h + t*t)
	expLnXi := math.Exp(lnXi)
	vega := invSqrt2Pi * expLnXi
	q1 := -invSqrt2 * (h + t)
	q2 := -invSqrt2 * (h - t)

	var b float64
	absQ1 := math.Abs(q1)
	absQ2 := math.Abs(q2)
	if absQ1 < threshold {
		z1 := q1 * q1
		num1 := ((((ca4*z1 + ca0)*z1 + ca1)*z1 + ca2)*z1 + ca3)
		den1 := ((((z1 + cb0)*z1 + cb1)*z1 + cb2)*z1 + cb3)
		erfc1 := 1.0 - q1*(num1/den1)
		if absQ2 < threshold {
			z2 := q2 * q2
			num2 := ((((ca4*z2 + ca0)*z2 + ca1)*z2 + ca2)*z2 + ca3)
			den2 := ((((z2 + cb0)*z2 + cb1)*z2 + cb2)*z2 + cb3)
			erfc2 := 1.0 - q2*(num2/den2)
			b = 0.5 * (bMax*erfc1 - bMinInv*erfc2)
		} else {
			b = 0.5 * (bMax*erfc1 - expLnXi*ErfcxCody_Baseline(q2))
		}
	} else {
		b = 0.5 * expLnXi * (ErfcxCody_Baseline(q1) - ErfcxCody_Baseline(q2))
	}
	if !(b > 0 && vega > 0) {
		return 0, false
	}

	x2OverS3 := h * h / s
	h2 := x2OverS3 - s*0.25
	h3 := h2*h2 - 3.0*(x2OverS3/s) - 0.25
	nu := (beta - b) / vega
	ds := nu * (1.0 + 0.5*h2*nu) / (1.0 + nu*(h2+h3*nu*(1.0/6.0)))

	if math.IsNaN(ds) || math.Abs(ds) > sqb1hMaxRelStep*s {
		return 0, false
	}
	sNext := s + ds
	if sNext <= sqb1hLo || sNext >= sqb1hHi {
		return 0, false
	}
	return sNext, true
}

// --- IV Tracker (from iv_tracker.go) ---

const DefaultRecenterBand = 1e-3

type IVTracker struct {
	s, k, t, r, ratio float64
	band              float64
	discIntrinsic     float64

	cached    bool
	refSigma  float64
	refC      float64
	vega      float64
	vomma     float64
	ultima    float64
	lastSigma float64

	updates   uint64
	recenters uint64
}

func NewIVTracker(S, K, T, r, ratio, band float64) *IVTracker {
	if band <= 0 {
		band = DefaultRecenterBand
	}
	return &IVTracker{s: S, k: K, t: T, r: r, ratio: ratio, band: band,
		discIntrinsic: callLowerBound(S, K, T, r)}
}

func callLowerBound(S, K, T, r float64) float64 {
	lb := S - K*math.Exp(-r*T)
	if lb < 0 {
		return 0
	}
	return lb
}

func (iv *IVTracker) Update(marketPrice float64) (sigma float64, recentered bool) {
	if math.IsNaN(marketPrice) || math.IsInf(marketPrice, 0) || marketPrice <= 0 {
		return iv.lastSigma, false
	}
	if marketPrice*iv.ratio <= iv.discIntrinsic {
		return iv.lastSigma, false
	}
	iv.updates++

	if !iv.cached || !(iv.vega > 0) {
		iv.recenter(marketPrice, iv.lastSigma)
		return iv.lastSigma, true
	}

	a1 := iv.vega
	a2 := 0.5 * iv.vomma
	a3 := iv.ultima / 6.0

	inv1 := 1.0 / a1
	inv2 := inv1 * inv1
	inv3 := inv2 * inv1
	inv5 := inv3 * inv2

	dC := marketPrice*iv.ratio - iv.refC

	b3 := (2*a2*a2 - a1*a3) * inv5
	term1 := inv1 * dC
	term2 := -(a2 * inv3) * dC * dC
	term3 := b3 * dC * dC * dC

	sigTaylor := iv.refSigma + term1 + term2 + term3

	if math.Abs(term3) > iv.band {
		iv.recenter(marketPrice, sigTaylor)
		return iv.lastSigma, true
	}

	if sigTaylor <= 0 || math.IsNaN(sigTaylor) || math.IsInf(sigTaylor, 0) {
		iv.recenter(marketPrice, iv.lastSigma)
		return iv.lastSigma, true
	}

	iv.lastSigma = sigTaylor
	return sigTaylor, false
}

func (iv *IVTracker) recenter(marketPrice, warmGuess float64) {
	sig := CalculateIVSQB1H(marketPrice, iv.s, iv.k, iv.t, iv.r, iv.ratio, warmGuess)
	iv.recenters++

	if sig <= 0 || math.IsNaN(sig) || math.IsInf(sig, 0) {
		if !iv.cached {
			iv.lastSigma = 0
		}
		return
	}

	iv.vega, iv.vomma, iv.ultima = blackScholesVolGreeks(iv.s, iv.k, iv.t, iv.r, sig)
	iv.refSigma = sig
	iv.refC = marketPrice * iv.ratio
	iv.lastSigma = sig
	iv.cached = true
}

func (iv *IVTracker) Sigma() float64 { return iv.lastSigma }
func (iv *IVTracker) S() float64     { return iv.s }
func (iv *IVTracker) T() float64     { return iv.t }

func (iv *IVTracker) Stats() (updates, recenters uint64) { return iv.updates, iv.recenters }

func (iv *IVTracker) Reparametrize(S, K, T, r float64) {
	iv.s, iv.k, iv.t, iv.r = S, K, T, r
	iv.discIntrinsic = callLowerBound(S, K, T, r)
	iv.cached = false
}

func (iv *IVTracker) Reset() { iv.cached = false }

func blackScholesVolGreeks(S, K, T, r, sigma float64) (vega, vomma, ultima float64) {
	if T <= 0 || sigma <= 0 || S <= 0 || K <= 0 {
		return 0, 0, 0
	}
	sqrtT := math.Sqrt(T)
	volSqrtT := sigma * sqrtT
	d1 := (math.Log(S/K) + (r + 0.5*sigma*sigma)*T) / volSqrtT
	d2 := d1 - volSqrtT
	pdf1 := NormalPDF(d1)
	vega = S * sqrtT * pdf1
	vomma = vega * d1 * d2 / sigma
	ultima = -vega / (sigma * sigma) * (d1*d2*(1-d1*d2) + d1*d1 + d2*d2)
	return
}

func CalculateIV(marketPrice, S, K, T, r, ratio, initialGuess float64) float64 {
	return CalculateIVSQB1H(marketPrice, S, K, T, r, ratio, initialGuess)
}
